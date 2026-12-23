#!/usr/bin/env python3
"""端到端流水线编排：原始网页 + IMDb 原始数据 -> out 中间产物 -> warehouse parquet。

阶段顺序（后一阶段依赖前一阶段产物）：
  1. imdb_index   构建 IMDb 标题索引
  2. parse_pages  解析 data/raw_htmls 下的 .html.gz 为 pages.jsonl
  3. classify     规则分类，产出 movies.csv / classification.csv / review.csv
  4. match_imdb   与 IMDb 匹配，产出 matched.csv / ambiguous.csv / unmatched.csv
  5. link_people  投影 IMDb 人员，产出 persons.csv / person_roles.csv
  6. warehouse    生成 13 张 parquet 表 + _manifest.json

用法：
  python3 python/run_pipeline.py                     # 全流程
  python3 python/run_pipeline.py --list              # 查看阶段
  python3 python/run_pipeline.py --stage 2           # 从第 2 阶段（分类）开始
  python3 python/run_pipeline.py --from classify     # 从某阶段开始
  python3 python/run_pipeline.py --to match_imdb     # 到某阶段结束
  python3 python/run_pipeline.py --dry-run           # 只打印将执行的命令
  python3 python/run_pipeline.py --sample 500        # 仅解析前 500 个网页（快速验证）

阶段编号（imdb_index 为自动前置，不占编号）：
  1 parse_pages / 2 classify / 3 match_imdb / 4 link_people / 5 warehouse

路径可通过环境变量或参数覆盖：
  --data / --raw-html / --out / --warehouse
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time

_HERE = os.path.dirname(os.path.abspath(__file__))          # python/
ROOT = os.path.dirname(_HERE)                               # 项目根
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from pipeline import config  # noqa: E402

SCRIPTS_DIR = os.path.join(_HERE, "asin_parse_match", "scripts")

# 阶段定义：name -> 脚本、产物（用于 --skip-existing 与完整性检查）
STAGES = [
    {
        "name": "imdb_index",
        "desc": "构建 IMDb 标题索引",
        "script": os.path.join(SCRIPTS_DIR, "imdb_index.py"),
        "outputs": ["imdb_title_index.pkl", "imdb_title_key_types.pkl"],
    },
    {
        "name": "parse_pages",
        "desc": "解析原始网页为 pages.jsonl",
        "script": os.path.join(SCRIPTS_DIR, "parse_pages.py"),
        "outputs": ["pages.jsonl"],
    },
    {
        "name": "classify",
        "desc": "电影分类",
        "script": os.path.join(SCRIPTS_DIR, "classify.py"),
        "outputs": ["classification.csv", "movies.csv", "review.csv"],
    },
    {
        "name": "match_imdb",
        "desc": "与 IMDb 匹配",
        "script": os.path.join(SCRIPTS_DIR, "match_imdb.py"),
        "outputs": ["matched.csv", "ambiguous.csv", "unmatched.csv"],
    },
    {
        "name": "link_people",
        "desc": "人员投影与关系边",
        "script": os.path.join(SCRIPTS_DIR, "link_people.py"),
        "outputs": ["persons.csv", "person_roles.csv"],
    },
    {
        "name": "warehouse",
        "desc": "生成 parquet 数仓表",
        "script": os.path.join(_HERE, "warehouse", "build_warehouse.py"),
        "outputs": ["_manifest.json"],
        "in_warehouse": True,
    },
]


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        description="端到端数据流水线编排",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    grp = ap.add_mutually_exclusive_group()
    grp.add_argument("--from", dest="start", default=None, help="从指定阶段名开始")
    grp.add_argument("--stage", type=int, default=None,
                     help="从第 N 个业务阶段开始（1 解析 / 2 分类 / 3 匹配 / 4 人员 / 5 建表）")
    ap.add_argument("--to", dest="end", default=None, help="到指定阶段结束（含）")
    ap.add_argument("--skip-existing", action="store_true", help="产物已齐备则跳过该阶段")
    ap.add_argument("--dry-run", action="store_true", help="只打印命令，不执行")
    ap.add_argument("--list", action="store_true", help="列出所有阶段")
    ap.add_argument("--sample", type=int, default=0,
                    help="仅解析前 N 个网页（设置 PARSE_LIMIT，快速验证用）")
    ap.add_argument("--review-max-lines", type=int, default=None,
                    help="warehouse 阶段评论读取行数上限，0 为全量（不传即全量）")
    ap.add_argument("--source-html-limit", type=int, default=None,
                    help="warehouse 阶段计算哈希的网页数上限，0 为全量（不传即全量）")
    ap.add_argument("--data", default=None, help="数据根目录（默认 data）")
    ap.add_argument("--raw-html", default=None, help="原始网页目录（默认 data/raw_htmls）")
    ap.add_argument("--out", default=None, help="中间产物目录（默认 data/full/out）")
    ap.add_argument("--warehouse", default=None, help="parquet 输出目录（默认 data/full/warehouse）")
    ap.add_argument("--python", default=sys.executable, help="Python 解释器")
    return ap.parse_args()


def resolve_paths(args: argparse.Namespace) -> dict[str, str]:
    """把参数/环境变量解析成最终路径，并同步进环境变量供子进程读取。"""
    data = args.data or config.DATA
    raw_html = args.raw_html or os.path.join(data, "raw_htmls")
    out = args.out or os.path.join(data, "full", "out")
    warehouse = args.warehouse or os.path.join(data, "full", "warehouse")
    env = dict(os.environ)
    env.update({
        "DATA_DIR": data,
        "RAW_HTML_DIR": raw_html,
        "OUT_DIR": out,
        "WAREHOUSE_DIR": warehouse,
        "PYTHONPATH": _HERE + os.pathsep + env.get("PYTHONPATH", ""),
    })
    if args.sample:
        env["PARSE_LIMIT"] = str(args.sample)
    return {"data": data, "raw_html": raw_html, "out": out,
            "warehouse": warehouse, "env": env}


def select_stages(start: str | None, end: str | None,
                  stage: int | None = None) -> list[dict]:
    """按名称区间或业务阶段序号截取要执行的阶段。

    业务阶段编号（imdb_index 为自动前置，不占编号）：
    1 parse_pages / 2 classify / 3 match_imdb / 4 link_people / 5 warehouse
    """
    numbered = [s for s in STAGES if s["name"] != "imdb_index"]

    if stage is not None:
        if not 1 <= stage <= len(numbered):
            raise SystemExit(f"--stage 取值应为 1~{len(numbered)}，当前为 {stage}")
        chosen = numbered[stage - 1:]
        # 解析之后到匹配都需要 IMDb 索引，自动补上前置阶段（已存在会自动跳过）
        if any(s["name"] in ("parse_pages", "classify", "match_imdb") for s in chosen):
            chosen = [STAGES[0]] + chosen
        return chosen

    names = [s["name"] for s in STAGES]
    i = names.index(start) if start else 0
    j = names.index(end) if end else len(STAGES) - 1
    if i > j:
        raise SystemExit(f"阶段区间非法：{start} 在 {end} 之后")
    return STAGES[i:j + 1]


def stage_outputs(stage: dict, paths: dict[str, str]) -> list[str]:
    """返回阶段应产出的绝对路径列表。"""
    base = paths["warehouse"] if stage.get("in_warehouse") else paths["out"]
    return [os.path.join(base, name) for name in stage["outputs"]]


def _p_out(paths: dict[str, str], name: str) -> str:
    return os.path.join(paths["out"], name)


def _p_raw(paths: dict[str, str], name: str) -> str:
    return os.path.join(paths["data"], "raw", name)


# 每个阶段运行前必须存在的输入
STAGE_INPUTS = {
    "imdb_index": lambda p: [_p_raw(p, "title.basics.tsv.gz")],
    "classify": lambda p: [
        _p_out(p, "pages.jsonl"),
        _p_out(p, "imdb_title_key_types.pkl"),
    ],
    "match_imdb": lambda p: [
        _p_out(p, "movies.csv"),
        _p_out(p, "imdb_title_index.pkl"),
        _p_raw(p, "title.basics.tsv.gz"),
        _p_raw(p, "title.crew.tsv.gz"),
        _p_raw(p, "title.principals.tsv.gz"),
        _p_raw(p, "name.basics.tsv.gz"),
    ],
    "link_people": lambda p: [
        _p_out(p, "matched.csv"),
        _p_out(p, "_crew_filtered.tsv"),
        _p_out(p, "_principals_filtered.tsv"),
        _p_out(p, "_names_filtered.tsv"),
    ],
    "warehouse": lambda p: [
        _p_out(p, "matched.csv"),
        _p_out(p, "ambiguous.csv"),
        _p_out(p, "unmatched.csv"),
        _p_out(p, "movies.csv"),
        _p_out(p, "pages.jsonl"),
        _p_out(p, "persons.csv"),
        _p_out(p, "person_roles.csv"),
        _p_raw(p, "movies.txt.gz"),
    ],
}


def check_stage_inputs(name: str, paths: dict[str, str], strict: bool = True) -> None:
    """逐阶段检查输入依赖，缺失时给出可执行的修复提示。"""
    if name == "parse_pages":
        root = paths["raw_html"]
        missing = [] if (os.path.isdir(root) and any(_iter_html(root))) else [
            f"{root}（目录不存在或没有 *.html.gz）"]
    elif name in STAGE_INPUTS:
        missing = [p for p in STAGE_INPUTS[name](paths) if not os.path.exists(p)]
    else:
        missing = []

    if not missing:
        return
    lines = [f"[错误] 阶段 {name} 缺少输入："]
    lines += [f"  - {m}" for m in missing]
    lines.append("请先运行前一阶段，或用 --stage 指定更靠前的阶段。")
    print("\n".join(lines))
    if strict:
        raise SystemExit(1)


REQUIRED_MODULES = ["bs4", "lxml", "pandas", "pyarrow"]


def preflight(python_exe: str) -> None:
    """检查目标解释器依赖是否齐备，避免跑到一半才失败。"""
    code = (
        "import importlib.util as u\n"
        f"mods={REQUIRED_MODULES!r}\n"
        "missing=[m for m in mods if u.find_spec(m) is None]\n"
        "print(','.join(missing))\n"
    )
    proc = subprocess.run([python_exe, "-c", code], capture_output=True, text=True)
    if proc.returncode != 0:
        print(f"[警告] 无法用 {python_exe} 做依赖预检：{proc.stderr.strip()[:200]}")
        return
    missing = proc.stdout.strip()
    if missing:
        print(f"[错误] 解释器 {python_exe} 缺少依赖：{missing}")
        print("        可选其一：")
        print(f"        1) {python_exe} -m pip install -r requirements.txt")
        print(f"        2) 用已装好依赖的解释器：python3 python/run_pipeline.py --python /opt/miniconda3/bin/python3 ...")
        raise SystemExit(1)


def check_inputs(paths: dict[str, str]) -> None:
    """启动前做输入自检，缺失时给出明确提示（不阻断 imdb_index 等无网页阶段）。"""
    raw = os.path.join(paths["data"], "raw")
    needed = ["title.basics.tsv.gz", "name.basics.tsv.gz",
              "title.crew.tsv.gz", "title.principals.tsv.gz"]
    missing = [n for n in needed if not os.path.exists(os.path.join(raw, n))]
    if missing:
        print(f"[警告] data/raw 缺少 IMDb 文件: {', '.join(missing)}")
    if not os.path.isdir(paths["raw_html"]):
        print(f"[警告] 原始网页目录不存在: {paths['raw_html']}")
    else:
        n_html = sum(1 for _ in _iter_html(paths["raw_html"]))
        if n_html == 0:
            print(f"[警告] 原始网页目录为空: {paths['raw_html']}（parse_pages 将产出空结果）")
        else:
            print(f"[信息] 原始网页数量: {n_html}")


def _iter_html(root: str):
    """遍历 .html.gz 文件。"""
    for _dirpath, _dirs, files in os.walk(root):
        for fn in files:
            if fn.endswith(".html.gz"):
                yield fn


def main() -> None:
    args = parse_args()
    if args.list:
        num = 0
        for s in STAGES:
            if s["name"] == "imdb_index":
                print(f"  0. {s['name']:<12} {s['desc']}（自动前置，索引存在则跳过）")
            else:
                num += 1
                print(f"  {num}. {s['name']:<12} {s['desc']}")
        return

    paths = resolve_paths(args)
    stages = select_stages(args.start, args.end, args.stage)

    print("=" * 70)
    print("数据流水线")
    print(f"  数据根目录 : {paths['data']}")
    print(f"  原始网页   : {paths['raw_html']}")
    print(f"  中间产物   : {paths['out']}")
    print(f"  parquet    : {paths['warehouse']}")
    print(f"  解释器     : {args.python}")
    print("=" * 70)

    if not args.dry_run:
        preflight(args.python)
    check_inputs(paths)
    os.makedirs(paths["out"], exist_ok=True)
    os.makedirs(paths["warehouse"], exist_ok=True)

    t_all = time.time()
    for idx, stage in enumerate(stages, 1):
        outputs = stage_outputs(stage, paths)
        print(f"\n[{idx}/{len(stages)}] {stage['name']} - {stage['desc']}")
        if args.skip_existing and all(os.path.exists(p) for p in outputs):
            print("  产物已存在，跳过（--skip-existing）")
            continue

        check_stage_inputs(stage["name"], paths, strict=not args.dry_run)

        cmd = [args.python, stage["script"]]
        if stage["name"] == "warehouse":
            cmd += ["--out-dir", paths["warehouse"]]
            if args.review_max_lines is not None:
                cmd += ["--review-max-lines", str(args.review_max_lines)]
            if args.source_html_limit is not None:
                cmd += ["--source-html-limit", str(args.source_html_limit)]

        print("  $ " + " ".join(cmd))
        if args.dry_run:
            continue

        t0 = time.time()
        proc = subprocess.run(cmd, env=paths["env"], cwd=ROOT)
        if proc.returncode != 0:
            raise SystemExit(f"阶段 {stage['name']} 失败（退出码 {proc.returncode}）")
        print(f"  完成，用时 {time.time() - t0:.1f}s")

        missing = [p for p in outputs if not os.path.exists(p)]
        if missing:
            print(f"  [警告] 阶段完成但缺少产物: {', '.join(os.path.basename(m) for m in missing)}")

    print(f"\n全部完成，总用时 {time.time() - t_all:.1f}s")


if __name__ == "__main__":
    main()
