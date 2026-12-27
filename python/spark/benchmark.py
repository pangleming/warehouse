"""Systematic benchmark: runs every query in queries.py and lineage.py and saves timings as JSON.

    python spark/benchmark.py --mode baseline                   # 3 runs of every query (raw tables)
    python spark/benchmark.py --mode optimized                  # after python spark/optimize.py
    python spark/benchmark.py --mode baseline --runs 5
    python spark/benchmark.py --only genre_top_pair,movies_by_year
    python spark/benchmark.py --category collaboration --skip genre_top_trio
    python spark/benchmark.py --param genre=Drama --param year=1995
    python spark/benchmark.py --compare benchmark_results/before.json benchmark_results/after.json

Output: <repo>/benchmark_results/benchmark_<label>_<timestamp>.json (rewritten after every query,
so a partial file survives an interruption) and benchmark_<label>_latest.json.

Method
  * One throw-away query first, so JVM start-up and class loading are not charged to a real query.
  * Every query runs `--runs` times; `first_ms` is the first run (cold file cache), the rest are warm.
  * Time = planning + execution + collecting the rows to the driver (what an application would wait for).
  * `result_hash` fingerprints the rows (order independent): the same hash before and after an
    optimization means the optimization did not change the answer.
Works on macOS, Linux and Windows (nothing is written through Spark/Hadoop).
"""
import argparse
import hashlib
import json
import os
import platform
import statistics
import subprocess
import sys
from datetime import datetime, timezone

import lineage
import queries
from common import OPTIMIZED_TABLES, ROOT, SCHEMAS, WAREHOUSE, get_spark

OUT_DIR = os.environ.get("BENCHMARK_DIR") or os.path.join(ROOT, "python", "spark", "benchmark_results")


def result_hash(rows):
    lines = sorted(json.dumps({k: round(v, 6) if isinstance(v, float) else v for k, v in r.items()},
                              sort_keys=True, default=str) for r in rows)
    return hashlib.sha1("\n".join(lines).encode("utf-8")).hexdigest()[:16]


def sh(cmd, stderr=False):
    """First line of a command's output, or None if it is not available (e.g. not a git repo)."""
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        text = out.stderr if stderr else out.stdout
        return text.strip().splitlines()[0] if out.returncode == 0 and text.strip() else None
    except Exception:
        return None


def metadata(spark, args):
    manifest = os.path.join(WAREHOUSE, "_manifest.json")
    params = None
    if os.path.exists(manifest):
        with open(manifest, encoding="utf-8") as f:
            params = json.load(f).get("params")
    return {
        "label": args.label, "mode": args.mode,
        "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "runs_per_query": args.runs,
        "machine": {"os": platform.platform(), "python": platform.python_version(),
                    "cpu_count": os.cpu_count(), "java": sh(["java", "-version"], stderr=True)},
        "spark": {"version": spark.version, "master": spark.sparkContext.master,
                  "driver_memory": spark.conf.get("spark.driver.memory", None),
                  "default_parallelism": spark.sparkContext.defaultParallelism,
                  "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions")},
        "git_commit": sh(["git", "-C", ROOT, "rev-parse", "--short", "HEAD"]),
        "warehouse_dir": WAREHOUSE,
        "parquet_build_params": params,   # e.g. review_max_lines: tells you if the data is partial
        "table_rows": {t: spark.table(t).count() for t in SCHEMAS},
        "optimized_table_rows": ({t: spark.table(t).count() for t in OPTIMIZED_TABLES}
                                 if args.mode == "optimized" else None),
    }


def cast_params(raw):
    defaults = {**queries.DEFAULTS, **lineage.DEFAULTS}
    out = {}
    for item in raw:
        key, value = item.split("=", 1)
        out[key] = type(defaults[key])(value) if key in defaults else value
    return out


def measure(spark, module, name, kind, category, runs, overrides, mode="baseline"):
    sql = module.QUERIES[name]["sql"] if kind == "query" else module.LINEAGE[name]["sql"]
    extra = {"mode": mode} if kind == "query" else {}   # lineage queries always read the raw tables
    used = {k: v for k, v in {**module.DEFAULTS, **overrides}.items() if f":{k}" in sql}
    entry = {"name": name, "kind": kind, "category": category,
             "mode": mode if kind == "query" else "raw tables (unchanged)", "params": used}
    times, last = [], None
    try:
        for _ in range(runs):
            spark.catalog.clearCache()
            last = module.run(spark, name, **extra, **overrides)
            if "skipped" in last:
                return {**entry, "status": "skipped", "reason": last["skipped"]}
            times.append(round(last["ms"], 1))
    except Exception as exc:                      # one failing query must not stop the benchmark
        return {**entry, "status": "error", "error": f"{type(exc).__name__}: {str(exc)[:500]}",
                "runs_ms": times}
    return {**entry, "status": "ok", "rows": len(last["rows"]), "result_hash": result_hash(last["rows"]),
            "runs_ms": times, "first_ms": times[0], "min_ms": min(times),
            "median_ms": round(statistics.median(times), 1), "mean_ms": round(statistics.mean(times), 1),
            "stdev_ms": round(statistics.stdev(times), 1) if len(times) > 1 else 0.0}


def write(path_label, doc):
    os.makedirs(OUT_DIR, exist_ok=True)
    for path in (path_label["file"], path_label["latest"]):
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(doc, f, indent=2, ensure_ascii=False)
        os.replace(tmp, path)


def compare(before_path, after_path):
    load = lambda p: {r["name"]: r for r in json.load(open(p, encoding="utf-8"))["results"]}
    a, b = load(before_path), load(after_path)
    print(f"{'query':28s}{'before ms':>12s}{'after ms':>12s}{'speedup':>9s}  same result")
    for name in a:
        x, y = a[name], b.get(name)
        if not y or x["status"] != "ok" or y["status"] != "ok":
            print(f"{name:28s}{'-':>12s}{'-':>12s}{'-':>9s}  ({x['status']} / {y['status'] if y else 'missing'})")
            continue
        same = "yes" if x["result_hash"] == y["result_hash"] else "NO  <-- check"
        print(f"{name:28s}{x['median_ms']:12.0f}{y['median_ms']:12.0f}{x['median_ms'] / y['median_ms']:9.2f}  {same}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["baseline", "optimized"], default="baseline",
                    help="baseline = raw tables; optimized = tables built by optimize.py")
    ap.add_argument("--label", help="name used in the file name (default: the mode)")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--only", help="comma-separated query names")
    ap.add_argument("--skip", default="", help="comma-separated query names to skip")
    ap.add_argument("--category", help="run one category (time, title, director, actor, collaboration, "
                                       "genre, reviews, combined, lineage)")
    ap.add_argument("--no-lineage", action="store_true")
    ap.add_argument("--param", action="append", default=[], metavar="KEY=VALUE")
    ap.add_argument("--compare", nargs=2, metavar=("BEFORE", "AFTER"))
    args = ap.parse_args()
    args.label = args.label or args.mode
    if args.compare:
        return compare(*args.compare)

    spark = get_spark("benchmark")
    queries.setup(spark, args.mode)
    lineage.setup(spark)
    spark.sql("SELECT count(*) FROM movie").collect()          # JVM warm-up

    plan = [(queries, n, "query", q["category"]) for n, q in queries.QUERIES.items()]
    if not args.no_lineage:
        plan += [(lineage, n, "lineage", "lineage") for n in lineage.LINEAGE]
    only = set(args.only.split(",")) if args.only else None
    skip = set(filter(None, args.skip.split(",")))
    unknown = (only or set()) | skip
    unknown -= {p[1] for p in plan}
    if unknown:
        sys.exit(f"Unknown query names: {sorted(unknown)}")
    plan = [p for p in plan if (not only or p[1] in only) and p[1] not in skip
            and (not args.category or p[3] == args.category)]

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    paths = {"file": os.path.join(OUT_DIR, f"benchmark_{args.label}_{stamp}.json"),
             "latest": os.path.join(OUT_DIR, f"benchmark_{args.label}_latest.json")}
    doc = {"meta": metadata(spark, args), "results": []}
    overrides = cast_params(args.param)
    for i, (module, name, kind, category) in enumerate(plan, 1):
        print(f"[{i}/{len(plan)}] {name} ...", end=" ", flush=True)
        res = measure(spark, module, name, kind, category, args.runs, overrides, args.mode)
        doc["results"].append(res)
        write(paths, doc)
        print({"ok": f"median {res.get('median_ms')} ms, {res.get('rows')} rows",
               "skipped": f"skipped ({res.get('reason')})",
               "error": f"ERROR {res.get('error')}"}[res["status"]])
    doc["meta"]["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    write(paths, doc)
    print("\nSaved:", paths["file"])


if __name__ == "__main__":
    main()
