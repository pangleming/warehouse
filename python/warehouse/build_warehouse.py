#!/usr/bin/env python3
"""把现有产物落成数据仓库 parquet 表。

数据来源（仅用这两类）：
- data/raw/movies.txt.gz                 Amazon Movies&TV 原始评论块（product/review 键值对）
- data/full/out/*.csv|jsonl              已产出的电影/人员元数据、asin<->tconst 映射、人员-电影映射

输出：data/full/warehouse/<table>.parquet + _manifest.json

为支持"小批量验证"，提供 --review-max-lines 与 --source-html-limit 两个截断参数，
默认 0 表示全量；需要快速验证时显式传一个小值即可。
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import os
import re
import sys
from collections import defaultdict
from datetime import datetime, timezone

import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))                  # .../python/warehouse
sys.path.insert(0, os.path.dirname(_HERE))                          # 允许 import schema / pipeline / asin_parse_match
sys.path.insert(0, _HERE)
from schema import TABLES, columns  # noqa: E402

from asin_parse_match.scripts.common import basic_clean  # noqa: E402
from pipeline.config import OUT, RAW, RAW_HTML, ROOT, WAREHOUSE  # noqa: E402

# 抓取日志为可选源（换机器时常缺失，缺失时用文件 mtime 兜底）
CRAWL_LOG = os.path.join(ROOT, "data", "full", "product", "products_p1.jsonl")
DEFAULT_OUT = WAREHOUSE

MATCHED = os.path.join(OUT, "matched.csv")
AMBIGUOUS = os.path.join(OUT, "ambiguous.csv")
UNMATCHED = os.path.join(OUT, "unmatched.csv")
MOVIES = os.path.join(OUT, "movies.csv")
PAGES = os.path.join(OUT, "pages.jsonl")
PERSONS = os.path.join(OUT, "persons.csv")
PERSON_ROLES = os.path.join(OUT, "person_roles.csv")
REVIEW_FILE = os.path.join(RAW, "movies.txt.gz")

IMDB_FILES = [
    "title.basics.tsv.gz", "title.crew.tsv.gz",
    "title.principals.tsv.gz", "name.basics.tsv.gz",
]


# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------

def to_int(v):
    """安全转 int；空值返回 None。"""
    try:
        if v in (None, "", "\\N"):
            return None
        return int(float(v))
    except (TypeError, ValueError):
        return None


def to_float(v):
    """安全转 float；空值返回 None。"""
    try:
        if v in (None, "", "\\N"):
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def sid(prefix: str, key: str, n: int = 16) -> str:
    """生成稳定的短哈希主键。"""
    return f"{prefix}_{hashlib.sha1(key.encode('utf-8')).hexdigest()[:n]}"


def sha1_file(path: str, chunk: int = 1 << 20) -> str:
    """流式计算文件 sha1。"""
    h = hashlib.sha1()
    with open(path, "rb") as f:
        for buf in iter(lambda: f.read(chunk), b""):
            h.update(buf)
    return h.hexdigest()


def mtime_iso(path: str) -> str:
    """文件修改时间转 UTC ISO 字符串。"""
    try:
        return datetime.fromtimestamp(os.path.getmtime(path), timezone.utc).isoformat()
    except OSError:
        return ""


def read_csv_rows(path: str) -> list[dict]:
    """读取带 BOM 的 CSV。"""
    with open(path, encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def read_jsonl(path: str, limit: int = 0) -> list[dict]:
    """读取 JSONL，可选行数上限。"""
    rows = []
    with open(path, encoding="utf-8") as f:
        for i, line in enumerate(f):
            if limit and i >= limit:
                break
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


# ---------------------------------------------------------------------------
# 写 parquet
# ---------------------------------------------------------------------------

NUMERIC = {
    "movie": {"start_year", "runtime_minutes", "imdb_rating",
              "n_product_editions"},
    "product": {"amazon_rating"},
    "person": {"birth_year", "death_year", "n_titles", "n_director",
               "n_writer", "n_cast", "n_other"},
    "movie_person": {"signing_order"},
    "review": {"score", "review_time"},
    "reviewer": {"review_count"},
    "product_movie": {"title_similarity", "director_matches", "actor_matches"},
}
BOOLS = {
    "product_movie": {"supports_bundle"},
}
# 需要固定成可空整型的列：分块写 parquet 时，某个 chunk 全有值、另一个 chunk 有缺值
# 会让 pandas 把同一列判成 int64 / double 两种类型，pyarrow 合并时 schema 不一致直接报错
INTEGER = {
    "review": {"review_time"},
}


def write_table(name: str, records: list[dict], out_dir: str) -> dict:
    """按 schema 列顺序写 parquet，返回 {rows, path}。"""
    df = _frame(name, records)
    path = os.path.join(out_dir, f"{name}.parquet")
    df.to_parquet(path, index=False, engine="pyarrow")
    return {"rows": int(len(df)), "path": path}


def _frame(name: str, records: list[dict]) -> pd.DataFrame:
    """把记录列表转成符合 schema 的 DataFrame（列顺序、数值列、布尔列统一）。"""
    cols = columns(name)
    df = pd.DataFrame(records, columns=cols)
    for c in NUMERIC.get(name, ()):
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    for c in INTEGER.get(name, ()):
        if c in df.columns and len(df.columns):
            df[c] = df[c].astype("Int64")
    for c in BOOLS.get(name, ()):
        if c in df.columns:
            df[c] = df[c].astype("boolean")
    # 其余列统一转成字符串，避免混合类型导致 pyarrow 报错
    for c in df.columns:
        if c in NUMERIC.get(name, ()) or c in BOOLS.get(name, ()):
            continue
        df[c] = df[c].map(lambda x: "" if x is None else str(x))
    return df


class TableWriter:
    """分块写 parquet：百万级行时避免把全部 dict 常驻内存（全量评论 791 万条会 OOM）。"""

    def __init__(self, name: str, out_dir: str, chunk_rows: int = 200_000):
        self.name = name
        self.out_dir = out_dir
        self.chunk_rows = chunk_rows
        self.buffer: list[dict] = []
        self.parts: list[str] = []
        self.rows = 0

    def append(self, record: dict) -> None:
        self.buffer.append(record)
        if len(self.buffer) >= self.chunk_rows:
            self.flush()

    def flush(self) -> None:
        if not self.buffer:
            return
        df = _frame(self.name, self.buffer)
        path = os.path.join(self.out_dir, f"{self.name}.part-{len(self.parts):04d}.parquet")
        df.to_parquet(path, index=False, engine="pyarrow")
        self.parts.append(path)
        self.rows += int(len(df))
        self.buffer = []

    def finish(self) -> dict:
        """把分块合并成 <name>.parquet，返回 {rows, path}。"""
        self.flush()
        target = os.path.join(self.out_dir, f"{self.name}.parquet")
        if len(self.parts) == 1:
            os.replace(self.parts[0], target)
        elif self.parts:
            import pyarrow.parquet as pq
            with pq.ParquetWriter(target, pq.read_schema(self.parts[0])) as writer:
                for path in self.parts:
                    writer.write_table(pq.read_table(path))
                    os.remove(path)
        else:
            _frame(self.name, []).to_parquet(target, index=False, engine="pyarrow")
        return {"rows": self.rows, "path": target}


# ---------------------------------------------------------------------------
# 源记录
# ---------------------------------------------------------------------------

def build_html_index() -> dict[str, str]:
    """asin -> raw_html 相对路径（同一 asin 多份时取字典序最小）。"""
    idx: dict[str, str] = {}
    for dirpath, _dirs, files in os.walk(RAW_HTML):
        for fn in files:
            if not fn.endswith(".html.gz"):
                continue
            asin = fn[: -len(".html.gz")]
            full = os.path.join(dirpath, fn)
            rel = os.path.relpath(full, ROOT)
            if asin not in idx or rel < idx[asin]:
                idx[asin] = rel
    return idx


def load_crawl_times() -> dict[str, str]:
    """asin -> 抓取时间（仅成功记录）。"""
    times: dict[str, str] = {}
    if not os.path.exists(CRAWL_LOG):
        return times
    with open(CRAWL_LOG, encoding="utf-8") as f:
        for line in f:
            try:
                d = json.loads(line)
            except json.JSONDecodeError:
                continue
            if d.get("success") and d.get("asin"):
                times[d["asin"]] = d.get("scraped_at", "")
    return times


def build_source_records(html_index: dict[str, str], crawl: dict[str, str],
                         html_limit: int) -> tuple[list[dict], dict[str, str]]:
    """生成源记录表；返回 (记录列表, asin->source_record_id 映射)。"""
    records: list[dict] = []

    # 1) IMDb 原始 TSV 文件级记录（文件过大，不计算内容哈希）
    for fn in IMDB_FILES:
        path = os.path.join(RAW, fn)
        if not os.path.exists(path):
            continue
        records.append({
            "source_record_id": sid("sr", f"imdb_tsv|{fn}"),
            "source_type": "imdb_tsv",
            "source_uri": os.path.relpath(path, ROOT),
            "snapshot_hash": "",
            "raw_locator": fn,
            "fetched_at": mtime_iso(path),
            "entity_hint": "",
        })

    # 2) 原始评论文件（文件级）
    records.append({
        "source_record_id": sid("sr", f"amazon_review_file|{REVIEW_FILE}"),
        "source_type": "amazon_review_file",
        "source_uri": os.path.relpath(REVIEW_FILE, ROOT),
        "snapshot_hash": "",  # 3.3GB，跳过内容哈希
        "raw_locator": "movies.txt.gz",
        "fetched_at": mtime_iso(REVIEW_FILE),
        "entity_hint": "",
    })

    # 3) Amazon 商品页 HTML 快照（小批量：仅前 N 个 asin 计算哈希）
    asin_to_sid: dict[str, str] = {}
    for asin in sorted(html_index)[:html_limit] if html_limit else sorted(html_index):
        rel = html_index[asin]
        full = os.path.join(ROOT, rel)
        s = sid("sr", f"amazon_html|{rel}")
        asin_to_sid[asin] = s
        records.append({
            "source_record_id": s,
            "source_type": "amazon_html",
            "source_uri": rel,
            "snapshot_hash": sha1_file(full),
            "raw_locator": f"asin:{asin}",
            "fetched_at": crawl.get(asin) or mtime_iso(full),
            "entity_hint": asin,
        })
    return records, asin_to_sid


# ---------------------------------------------------------------------------
# 评论解析
# ---------------------------------------------------------------------------

_KEY_RE = re.compile(r"^(product/[A-Za-z]+|review/[A-Za-z]+):\s?(.*)$")


def parse_review_blocks(path: str, max_lines: int = 0):
    """流式解析 Amazon 评论块，逐个 yield (字段dict, 起始行号, 原始块文本)。"""
    with gzip.open(path, "rt", encoding="utf-8", errors="replace") as f:
        block: dict[str, str] = {}
        raw_lines: list[str] = []
        start_line = 0
        last_key = ""
        for ln, line in enumerate(f, start=1):
            if max_lines and ln > max_lines:
                break
            s = line.rstrip("\n")
            if s.strip() == "":
                if block:
                    yield block, start_line, "\n".join(raw_lines)
                block, raw_lines, start_line, last_key = {}, [], 0, ""
                continue
            m = _KEY_RE.match(s)
            if m:
                if start_line == 0:
                    start_line = ln
                last_key = m.group(1)
                block[last_key] = m.group(2)
                raw_lines.append(s)
            elif block:
                # 续行（如 review/text 内含换行）拼到上一个键
                block[last_key] += "\n" + s
                raw_lines.append(s)
        if block:
            yield block, start_line, "\n".join(raw_lines)


def build_reviews(max_lines: int, source_writer: TableWriter, out_dir: str):
    """构建 reviewer / review / review_mapping 以及评论块源记录。

    review 与 review_mapping 是全库最大的两张表（全量约 791 万行），
    按块流式落盘，只把 reviewer 维度留在内存里。
    """
    reviewers: dict[str, dict] = {}
    reviews = TableWriter("review", out_dir)
    mappings = TableWriter("review_mapping", out_dir)
    seen_review: set[str] = set()
    file_mtime = mtime_iso(REVIEW_FILE)
    file_rel = os.path.relpath(REVIEW_FILE, ROOT)
    blocks = 0

    for block, start_line, raw in parse_review_blocks(REVIEW_FILE, max_lines):
        product_id = (block.get("product/productId") or "").strip()
        user_id = (block.get("review/userId") or "").strip()
        t = to_int(block.get("review/time"))
        if not product_id or not user_id:
            continue

        blocks += 1
        if blocks % 500_000 == 0:
            print(f"  评论块 {blocks:,} 已处理", flush=True)

        reviewer_id = sid("rvw", user_id)
        name = (block.get("review/profileName") or "").strip()
        slot = reviewers.get(reviewer_id)
        if slot is None:
            reviewers[reviewer_id] = {"reviewer_id": reviewer_id,
                                      "display_name": name, "review_count": 1}
        else:
            slot["review_count"] += 1
            if name:
                slot["display_name"] = name

        review_id = sid("rev", f"{product_id}|{user_id}|{t}")

        # 原始评论块源记录
        raw_review_id = sid("revraw", f"{product_id}|{user_id}|{t}|{raw}")
        source_record_id = sid("sr", f"amazon_review|{product_id}|{user_id}|{t}")
        if review_id in seen_review:
            continue
        seen_review.add(review_id)

        dt = ""
        if t:
            try:
                dt = datetime.fromtimestamp(t, timezone.utc).isoformat()
            except (OverflowError, OSError, ValueError):
                dt = ""

        reviews.append({
            "review_id": review_id,
            "product_id": product_id,
            "reviewer_id": reviewer_id,
            "summary": (block.get("review/summary") or "").strip(),
            "review_text": (block.get("review/text") or "").strip(),
            "score": to_float(block.get("review/score")),
            "review_time": t,
            "review_datetime": dt,
            "helpfulness": (block.get("review/helpfulness") or "").strip(),
        })
        mappings.append({
            "logical_review_id": review_id,
            "raw_review_id": raw_review_id,
            "product_id": product_id,
            "reviewer_id": reviewer_id,
            "match_evidence": f"asin+user+time;line:{start_line}",
        })
        source_writer.append({
            "source_record_id": source_record_id,
            "source_type": "amazon_review",
            "source_uri": file_rel,
            "snapshot_hash": hashlib.sha1(raw.encode("utf-8")).hexdigest(),
            "raw_locator": f"line:{start_line}",
            "fetched_at": file_mtime,
            "entity_hint": product_id,
        })

    return list(reviewers.values()), reviews, mappings


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------

def main() -> None:
    ap = argparse.ArgumentParser(description="构建数据仓库 parquet 表")
    ap.add_argument("--out-dir", default=DEFAULT_OUT)
    ap.add_argument("--review-max-lines", type=int, default=0,
                    help="评论文件最大读取行数；0 表示全量（默认）")
    ap.add_argument("--source-html-limit", type=int, default=0,
                    help="计算哈希的原始网页数量上限；0 表示全量（默认）")
    args = ap.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)
    manifest: dict[str, dict] = {}

    matched = read_csv_rows(MATCHED)
    ambiguous = read_csv_rows(AMBIGUOUS)
    unmatched = read_csv_rows(UNMATCHED)
    movies = read_csv_rows(MOVIES)
    pages = read_jsonl(PAGES)
    print(f"输入: matched={len(matched)} ambiguous={len(ambiguous)} "
          f"unmatched={len(unmatched)} pages={len(pages)}", flush=True)

    movie_by_asin = {r["asin"]: r for r in movies}

    # ---- SourceRecord（含 html 子集）----
    html_index = build_html_index()
    crawl = load_crawl_times()
    source_records, asin_to_sid = build_source_records(
        html_index, crawl, args.source_html_limit)
    print(f"source_record(html/imdb)={len(source_records)}", flush=True)

    # ---- Movie ----
    by_tconst: dict[str, list[dict]] = defaultdict(list)
    for r in matched:
        if r.get("imdb_tconst"):
            by_tconst[r["imdb_tconst"]].append(r)

    movie_rows = []
    for tcid, rows in by_tconst.items():
        rep = max(rows, key=lambda r: to_float(r.get("match_score")) or 0)
        ratings = [to_float(movie_by_asin[a].get("imdb_rating"))
                   for a in {r["asin"] for r in rows}
                   if a in movie_by_asin and to_float(movie_by_asin[a].get("imdb_rating"))]
        movie_rows.append({
            "movie_id": tcid,
            "primary_title": rep.get("imdb_title", ""),
            "original_title": rep.get("imdb_original_title", ""),
            "start_year": to_int(rep.get("imdb_year")),
            "runtime_minutes": to_int(rep.get("imdb_runtime")),
            "genres": rep.get("imdb_genres", ""),
            "title_type": rep.get("imdb_type", ""),
            "imdb_rating": max(ratings) if ratings else None,
            "n_product_editions": len({r["asin"] for r in rows}),
        })
    manifest["movie"] = write_table("movie", movie_rows, args.out_dir)
    print(f"movie={manifest['movie']['rows']}", flush=True)

    # ---- Product ----
    product_rows = []
    for p in pages:
        asin = p.get("asin", "")
        product_rows.append({
            "product_id": asin,
            "title": p.get("title", ""),
            "media_format": p.get("media_format", ""),
            "format_values": " | ".join(p.get("format_values") or []),
            "studio": p.get("studio", ""),
            "release_date_raw": p.get("release_date_raw", ""),
            "amazon_rating": to_float(p.get("amazon_rating")),
            "breadcrumb": p.get("breadcrumb", ""),
            "source_record_id": asin_to_sid.get(asin, ""),
            "source": "amazon_page",
        })
    manifest["product"] = write_table("product", product_rows, args.out_dir)
    print(f"product={manifest['product']['rows']}", flush=True)

    # ---- ProductMovie ----
    pm_by_product: dict[str, int] = defaultdict(int)
    for r in matched:
        pm_by_product[r["asin"]] += 1
    pm_rows = []
    for r in matched:
        asin, tcid = r["asin"], r.get("imdb_tconst", "")
        bundle = pm_by_product[asin] > 1
        pm_rows.append({
            "product_id": asin,
            "movie_id": tcid,
            "match_basis": r.get("evidence", ""),
            "match_confidence": r.get("match_confidence", ""),
            "title_similarity": to_float(r.get("title_sim")),
            "director_matches": to_int(r.get("director_matches")),
            "actor_matches": to_int(r.get("actor_matches")),
            "supports_bundle": bundle,
            "source": "imdb_match",
        })
    manifest["product_movie"] = write_table("product_movie", pm_rows, args.out_dir)
    print(f"product_movie={manifest['product_movie']['rows']}", flush=True)

    # ---- Person / PersonAlias ----
    person_src = read_csv_rows(PERSONS)
    person_rows = []
    for r in person_src:
        person_rows.append({
            "person_id": r["person_key"],
            "canonical_name": r.get("primary_name", ""),
            "birth_year": to_int(r.get("birth_year")),
            "death_year": to_int(r.get("death_year")),
            "professions": r.get("professions", ""),
            "external_id": r.get("imdb_nconst", ""),
            "external_id_source": "imdb",
            "n_titles": to_int(r.get("n_titles")),
            "n_director": to_int(r.get("n_director")),
            "n_writer": to_int(r.get("n_writer")),
            "n_cast": to_int(r.get("n_cast")),
            "n_other": to_int(r.get("n_other")),
        })
    manifest["person"] = write_table("person", person_rows, args.out_dir)
    print(f"person={manifest['person']['rows']}", flush=True)

    # 别名：① IMDb 规范名 ② Amazon 页面写法（仅当归一化姓名全局唯一对应一人）
    alias_rows: list[dict] = []
    for r in person_src:
        nm = basic_clean(r.get("primary_name", ""))
        alias_rows.append({
            "person_id": r["person_key"],
            "alias": r.get("primary_name", ""),
            "alias_norm": nm,
            "alias_type": "primary",
            "source": "imdb_name_basics",
            "observed_count": 1,
        })
    # 页面写法与规范名可能差在 "(III)" 这类消歧后缀，去掉括号后再比对。
    # 仅当该归一化姓名在全库唯一对应一人时才记录，避免同名误挂。
    def alias_key(name: str) -> str:
        return basic_clean(re.sub(r"\([^)]*\)", " ", name))

    key_to_person: dict[str, set[str]] = defaultdict(set)
    for r in person_src:
        k = alias_key(r.get("primary_name", ""))
        if k:
            key_to_person[k].add(r["person_key"])
    unique_key = {k: next(iter(v)) for k, v in key_to_person.items() if len(v) == 1}

    seen_alias: dict[tuple[str, str], int] = defaultdict(int)
    alias_text: dict[tuple[str, str], str] = {}
    for p in pages:
        for field in ("directors", "actors", "writers", "producers"):
            for nm in (p.get(field) or []):
                pid = unique_key.get(alias_key(nm))
                if not pid or not str(nm).strip():
                    continue
                norm = basic_clean(nm)
                seen_alias[(pid, norm)] += 1
                alias_text[(pid, norm)] = str(nm).strip()
    primary_norm = {(r["person_key"], basic_clean(r.get("primary_name", ""))) for r in person_src}
    for (pid, norm), cnt in seen_alias.items():
        if (pid, norm) in primary_norm:
            continue  # 与规范名完全一致，不重复记别名
        alias_rows.append({
            "person_id": pid,
            "alias": alias_text[(pid, norm)],
            "alias_norm": norm,
            "alias_type": "page_name",
            "source": "amazon_page",
            "observed_count": cnt,
        })
    manifest["person_alias"] = write_table("person_alias", alias_rows, args.out_dir)
    print(f"person_alias={manifest['person_alias']['rows']}", flush=True)

    # ---- MoviePerson ----
    role_src = read_csv_rows(PERSON_ROLES)
    mp_rows = [{
        "movie_id": r["imdb_tconst"],
        "person_id": r["person_key"],
        "role": r.get("role", ""),
        "signing_order": to_int(r.get("ordering")),
        "character_name": r.get("character", ""),
        "source": r.get("role_source", ""),
    } for r in role_src]
    manifest["movie_person"] = write_table("movie_person", mp_rows, args.out_dir)
    print(f"movie_person={manifest['movie_person']['rows']}", flush=True)

    # ---- Reviewer / Review / ReviewMapping ----
    # 评论块源记录与 html 源记录同属 source_record，共用同一个分块写入器
    source_writer = TableWriter("source_record", args.out_dir)
    for record in source_records:
        source_writer.append(record)
    reviewer_rows, review_writer, mapping_writer = build_reviews(
        args.review_max_lines, source_writer, args.out_dir)
    manifest["reviewer"] = write_table("reviewer", reviewer_rows, args.out_dir)
    manifest["review"] = review_writer.finish()
    manifest["review_mapping"] = mapping_writer.finish()
    print(f"reviewer={manifest['reviewer']['rows']} "
          f"review={manifest['review']['rows']} "
          f"review_mapping={manifest['review_mapping']['rows']}", flush=True)

    # ---- SourceRecord 落盘（含 html 子集 + 评论块）----
    manifest["source_record"] = source_writer.finish()
    print(f"source_record={manifest['source_record']['rows']}", flush=True)

    # ---- FieldAssertion / FieldSelection ----
    imdb_title_sr = sid("sr", f"imdb_tsv|{IMDB_FILES[0]}")
    assertion_rows: list[dict] = []
    selection_rows: list[dict] = []
    for tcid, rows in by_tconst.items():
        rep = max(rows, key=lambda r: to_float(r.get("match_score")) or 0)
        asin = rep["asin"]
        mrow = movie_by_asin.get(asin, {})
        amazon_sid = asin_to_sid.get(asin, "")
        # (字段, imdb 值, amazon 值, amazon 来源规则)
        cands = [
            ("title", rep.get("imdb_title", ""), rep.get("title", ""), "title_selector"),
            ("start_year", rep.get("imdb_year", ""),
             mrow.get("product_year") or mrow.get("prime_release_year") or "", "release_year_pattern"),
            ("runtime_minutes", rep.get("imdb_runtime", ""),
             rep.get("page_runtime") or mrow.get("runtime_minutes") or "", "runtime_pattern"),
            ("genres", rep.get("imdb_genres", ""),
             rep.get("page_genres") or mrow.get("genres") or "", "genre_breadcrumb"),
        ]
        for field, imdb_v, ama_v, rule in cands:
            cids = []
            imdb_id = amazon_id = ""
            if str(imdb_v).strip():
                imdb_id = sid("fa", f"movie|{tcid}|{field}|imdb|{imdb_v}")
                assertion_rows.append({
                    "assertion_id": imdb_id, "entity_type": "movie", "entity_id": tcid,
                    "field_name": field, "candidate_value": str(imdb_v),
                    "source_type": "imdb_tsv", "source_record_id": imdb_title_sr,
                    "extract_rule": "direct_column", "confidence": "high",
                    "quality_status": "accepted",
                })
                cids.append(imdb_id)
            if str(ama_v).strip():
                amazon_id = sid("fa", f"movie|{tcid}|{field}|amazon|{ama_v}")
                assertion_rows.append({
                    "assertion_id": amazon_id, "entity_type": "movie", "entity_id": tcid,
                    "field_name": field, "candidate_value": str(ama_v),
                    "source_type": "amazon_page", "source_record_id": amazon_sid,
                    "extract_rule": rule, "confidence": "medium",
                    "quality_status": "candidate",
                })
                cids.append(amazon_id)
            if not cids:
                continue
            chosen = imdb_id or amazon_id
            chosen_val = str(imdb_v) if imdb_id else str(ama_v)
            selection_rows.append({
                "selection_id": sid("fs", f"movie|{tcid}|{field}"),
                "entity_type": "movie", "entity_id": tcid, "field_name": field,
                "chosen_value": chosen_val, "chosen_assertion_id": chosen,
                "candidate_count": len(cids),
                "selection_rule": "imdb_authoritative" if imdb_id else "only_candidate",
                "reason": "IMDb 元数据权威，优先采用" if imdb_id else "仅 Amazon 侧有值",
                "confidence": "high" if imdb_id else "medium",
            })
    manifest["field_assertion"] = write_table("field_assertion", assertion_rows, args.out_dir)
    manifest["field_selection"] = write_table("field_selection", selection_rows, args.out_dir)
    print(f"field_assertion={manifest['field_assertion']['rows']} "
          f"field_selection={manifest['field_selection']['rows']}", flush=True)

    # ---- MergeDecision ----
    md_rows = []
    for r in matched:
        md_rows.append({
            "decision_id": sid("md", f"{r['asin']}|{r.get('imdb_tconst','')}"),
            "entity_type": "product_movie", "target_entity_id": r.get("imdb_tconst", ""),
            "source_entity_id": r["asin"], "decision": "accept",
            "rule": r.get("evidence", ""), "evidence": r.get("evidence", ""),
            "confidence": r.get("match_confidence", ""),
        })
    for r in ambiguous:
        md_rows.append({
            "decision_id": sid("md", f"{r['asin']}|{r.get('imdb_tconst','')}|amb"),
            "entity_type": "product_movie", "target_entity_id": r.get("imdb_tconst", ""),
            "source_entity_id": r["asin"], "decision": "ambiguous",
            "rule": r.get("evidence", ""), "evidence": r.get("runner_up", ""),
            "confidence": r.get("match_confidence", ""),
        })
    for r in unmatched:
        md_rows.append({
            "decision_id": sid("md", f"{r['asin']}|unmatched"),
            "entity_type": "product_movie", "target_entity_id": "",
            "source_entity_id": r["asin"], "decision": "reject",
            "rule": r.get("reason", ""), "evidence": r.get("best_evidence", ""),
            "confidence": r.get("class_confidence", ""),
        })
    manifest["merge_decision"] = write_table("merge_decision", md_rows, args.out_dir)
    print(f"merge_decision={manifest['merge_decision']['rows']}", flush=True)

    # ---- 清单 ----
    for name, meta in manifest.items():
        meta["description"] = TABLES[name][0]
        meta["columns"] = columns(name)
    manifest_doc = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "params": {
            "review_max_lines": args.review_max_lines,
            "source_html_limit": args.source_html_limit,
        },
        "tables": manifest,
    }
    with open(os.path.join(args.out_dir, "_manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest_doc, f, ensure_ascii=False, indent=2)
    print(f"\n输出目录: {args.out_dir}")
    print("完成。")


if __name__ == "__main__":
    main()
