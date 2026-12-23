#!/usr/bin/env python3
"""把 warehouse 的 parquet 导出为人工核查格式。

产出（默认 data/full/review/）：
- quality_report.html   一览：行数、主键重复、空值率、外键完整性、分布、样例行
- <table>.csv           每张表的可读 CSV（UTF-8 BOM，Excel 直接打开）
- _export_manifest.json 导出清单

用法：
  python3 python/warehouse/export_review.py
  python3 python/warehouse/export_review.py --csv-rows 0          # CSV 全量
  python3 python/warehouse/export_review.py --tables movie,person  # 只导部分
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone

import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(_HERE))
from pipeline.config import DATA, WAREHOUSE  # noqa: E402

DEFAULT_OUT = os.path.join(DATA, "full", "review")

# 每张表的主键（用于重复检查）
KEYS: dict[str, list[str]] = {
    "movie": ["movie_id"],
    "product": ["product_id"],
    "product_movie": ["product_id", "movie_id"],
    "person": ["person_id"],
    "person_alias": ["person_id", "alias_norm"],
    "movie_person": ["movie_id", "person_id", "role"],
    "reviewer": ["reviewer_id"],
    "review": ["review_id"],
    "review_mapping": ["logical_review_id"],
    "source_record": ["source_record_id"],
    "field_assertion": ["assertion_id"],
    "merge_decision": ["decision_id"],
    "field_selection": ["selection_id"],
}

# 外键完整性检查：(子表, 子列, 父表, 父列)
FKS = [
    ("product_movie", "movie_id", "movie", "movie_id"),
    ("product_movie", "product_id", "product", "product_id"),
    ("movie_person", "movie_id", "movie", "movie_id"),
    ("movie_person", "person_id", "person", "person_id"),
    ("person_alias", "person_id", "person", "person_id"),
    ("review", "product_id", "product", "product_id"),
    ("review_mapping", "logical_review_id", "review", "review_id"),
    ("field_selection", "entity_id", "movie", "movie_id"),
]

# 需要看分布的类别列
DIST = {
    "movie": ["title_type", "status", "match_confidence"],
    "product": ["media_format"],
    "product_movie": ["relation_type", "match_confidence", "supports_bundle"],
    "movie_person": ["role"],
    "review": ["score"],
    "merge_decision": ["decision"],
    "field_assertion": ["entity_type", "field_name", "quality_status"],
}

TABLE_ORDER = list(KEYS.keys())


def null_rate(series: pd.Series) -> float:
    """空值率：NaN 与纯空白字符串都算空。

    不用 `dtype == object` 判断：pandas 3 从 parquet 读字符串列得到的是 `str`
    类型而不是 object，那样会漏掉空串，把 99.7% 的空列报成 0.0%。
    """
    text = series.astype("string")
    empty = text.isna() | (text.str.strip() == "")
    return float(empty.mean())


def load_tables(warehouse: str) -> dict[str, pd.DataFrame]:
    """读取 warehouse 下所有 parquet。"""
    tables: dict[str, pd.DataFrame] = {}
    for name in TABLE_ORDER:
        path = os.path.join(warehouse, f"{name}.parquet")
        if os.path.exists(path):
            tables[name] = pd.read_parquet(path)
    return tables


def main() -> None:
    ap = argparse.ArgumentParser(description="parquet -> 人工核查格式")
    ap.add_argument("--warehouse", default=WAREHOUSE)
    ap.add_argument("--out", default=DEFAULT_OUT)
    ap.add_argument("--tables", default="", help="逗号分隔的表名，默认全部")
    ap.add_argument("--csv-rows", type=int, default=5000,
                    help="每张 CSV 导出行数上限，0 表示全量")
    ap.add_argument("--sample", type=int, default=20, help="报告中的样例行数")
    ap.add_argument("--no-csv", action="store_true", help="只生成报告，不导 CSV")
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)
    tables = load_tables(args.warehouse)
    if not tables:
        raise SystemExit(f"未在 {args.warehouse} 找到 parquet，请先运行 build_warehouse.py")

    selected = [t.strip() for t in args.tables.split(",") if t.strip()] or list(tables)
    selected = [t for t in selected if t in tables]

    manifest: dict[str, dict] = {}
    overview_rows = []
    fk_rows = []
    sections_html: list[str] = []

    for name in selected:
        df = tables[name]
        key_cols = [c for c in KEYS.get(name, []) if c in df.columns]
        dup = int(df.duplicated(subset=key_cols).sum()) if key_cols else 0
        overview_rows.append({
            "表": name,
            "行数": len(df),
            "列数": len(df.columns),
            "主键": " + ".join(key_cols) or "-",
            "主键重复行": dup,
        })

        # 空值率（按列）
        null_rows = [{"列": c, "空值率": f"{null_rate(df[c]):.1%}"}
                     for c in df.columns]
        null_df = pd.DataFrame(null_rows)

        # 分布
        dist_html = ""
        for c in DIST.get(name, []):
            if c in df.columns:
                vc = df[c].value_counts(dropna=False).head(10)
                dist_df = pd.DataFrame({c: vc.index.astype(str), "数量": vc.values})
                dist_html += f"<h4>{c}</h4>" + dist_df.to_html(
                    index=False, classes="tbl", border=0)

        # 样例行
        sample_df = df.head(args.sample)

        sections_html.append(f"""
        <section>
          <h2>{name}</h2>
          <p class="muted">行数 {len(df)}，列数 {len(df.columns)}，主键重复 {dup}</p>
          <h3>空值率</h3>
          {null_df.to_html(index=False, classes="tbl", border=0)}
          {('<h3>分布</h3>' + dist_html) if dist_html else ''}
          <h3>样例（前 {min(args.sample, len(df))} 行）</h3>
          {sample_df.to_html(index=False, classes="tbl", border=0, max_cols=20)}
        </section>
        """)

        # CSV 导出
        if not args.no_csv:
            out_df = df if args.csv_rows == 0 else df.head(args.csv_rows)
            csv_path = os.path.join(args.out, f"{name}.csv")
            out_df.to_csv(csv_path, index=False, encoding="utf-8-sig")
            manifest[name] = {"rows": len(df), "csv_rows": len(out_df), "csv": csv_path}

    # 外键完整性
    for child, ccol, parent, pcol in FKS:
        if child not in tables or parent not in tables:
            continue
        if ccol not in tables[child].columns or pcol not in tables[parent].columns:
            continue
        child_vals = tables[child][ccol].dropna().astype(str)
        child_vals = child_vals[child_vals.str.strip() != ""]
        parent_set = set(tables[parent][pcol].dropna().astype(str))
        missing = child_vals[~child_vals.isin(parent_set)]
        fk_rows.append({
            "子表": child,
            "子列": ccol,
            "父表": parent,
            "匹配率": f"{(1 - len(missing) / len(child_vals)):.2%}" if len(child_vals) else "-",
            "未匹配数": int(len(missing)),
            "未匹配示例": ", ".join(map(str, missing.head(5))),
        })

    overview_df = pd.DataFrame(overview_rows)
    fk_df = pd.DataFrame(fk_rows) if fk_rows else pd.DataFrame([{"说明": "无可检查的外键"}])

    html = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>数据质量核查报告</title>
<style>
  body {{ font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif;
         margin: 32px; color: #1f2328; background: #fff; }}
  h1 {{ font-size: 22px; }} h2 {{ margin-top: 36px; border-left: 4px solid #0969da;
       padding-left: 10px; }} h3 {{ font-size: 15px; color: #57606a; }}
  h4 {{ font-size: 13px; color: #57606a; margin: 14px 0 4px; }}
  .muted {{ color: #57606a; font-size: 13px; }}
  table.tbl {{ border-collapse: collapse; font-size: 12px; margin: 8px 0 16px;
               max-width: 100%; display: block; overflow-x: auto; }}
  table.tbl th, table.tbl td {{ border: 1px solid #d0d7de; padding: 4px 8px;
               white-space: nowrap; }}
  table.tbl th {{ background: #f6f8fa; }}
  section {{ page-break-inside: avoid; }}
</style></head><body>
<h1>数据质量核查报告</h1>
<p class="muted">生成时间 {datetime.now(timezone.utc).isoformat()} · 来源 {args.warehouse}</p>
<h2>总览</h2>
{overview_df.to_html(index=False, classes="tbl", border=0)}
<h2>外键完整性</h2>
{fk_df.to_html(index=False, classes="tbl", border=0)}
{''.join(sections_html)}
</body></html>"""

    report_path = os.path.join(args.out, "quality_report.html")
    with open(report_path, "w", encoding="utf-8") as f:
        f.write(html)

    with open(os.path.join(args.out, "_export_manifest.json"), "w", encoding="utf-8") as f:
        json.dump({"generated_at": datetime.now(timezone.utc).isoformat(),
                   "warehouse": args.warehouse, "tables": manifest},
                  f, ensure_ascii=False, indent=2)

    print(f"报告: {report_path}")
    print(f"CSV : {args.out}（每表上限 {args.csv_rows or '全量'} 行）")
    print(f"表数量: {len(manifest)}")


if __name__ == "__main__":
    main()
