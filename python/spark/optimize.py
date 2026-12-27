"""Builds the optimized tables that the "optimized" version of every query reads.

    python spark/optimize.py                 # builds everything (overwrites previous output)
    python spark/optimize.py --only dim_movie,agg_actor_pair

Workflow
    python spark/benchmark.py --mode baseline
    python spark/optimize.py
    python spark/benchmark.py --mode optimized
    python spark/benchmark.py --compare benchmark_results/benchmark_baseline_latest.json \\
                                        benchmark_results/benchmark_optimized_latest.json

Output: <repo>/python/spark/optimized/<table>/ (Parquet + Snappy) and
benchmark_results/optimize_<time>.json (build time, rows and size of every table, size of the raw data,
for the storage-cost part of the report).

Optimizations applied (each one answers a specific cost of the baseline queries):
  1. Reviews are de-duplicated, scored for sentiment and reduced to 5 columns ONCE (fact_review).
     Baseline repeats a join + DISTINCT over the full review text, and the sentiment UDF, on every query.
  2. dim_movie: one row per movie with the versions, parsed release date (year, quarter, month,
     weekday), genre array and review statistics already computed. Time/title/genre/rating
     queries become a filter on one small table; its Parquet is sorted by start_year so
     min/max statistics let Spark skip row groups.
  3. Pre-aggregated collaborations (actor pairs, trios per genre, director-actor, movies per person).
     They replace 2- and 3-way self-joins of the cast table.
  4. Partitioning only on columns that queries filter on: genre, kind (director/actor).
     A query for one genre reads one folder instead of the whole table.
  5. Parquet + Snappy, controlled number of files per table (no thousands of tiny files).
Every optimized table is built from the same CTEs as the baseline queries, so both versions
share one definition of "review", "release date", "cast" and "genre".
"""
import argparse
import json
import os
import shutil
import sys
import time
from datetime import datetime

import queries
from common import OPTIMIZED, ROOT, WAREHOUSE, get_spark

REPORT_DIR = os.environ.get("BENCHMARK_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "benchmark_results")
CTE = queries.CTE


def folder_mb(path):
    total = sum(os.path.getsize(os.path.join(d, f)) for d, _, files in os.walk(path) for f in files)
    return round(total / 1024 ** 2, 2)


def preflight():
    """Spark needs Hadoop's winutils to WRITE local files on Windows (reading works without it)."""
    if os.name == "nt" and not os.environ.get("HADOOP_HOME"):
        sys.exit("Windows: writing Parquet needs winutils.exe and hadoop.dll.\n"
                 "Download a build matching your Spark's Hadoop version, put it in C:\\hadoop\\bin and set\n"
                 "HADOOP_HOME=C:\\hadoop. On macOS/Linux nothing is needed.")


# Each table: name -> (SQL, writer options). Tables are built in this order; later ones read earlier ones.
def definitions():
    sentiment_cols = "sentiment(concat_ws('. ', summary, review_text))"
    return {
        "fact_review": dict(
            sql=f"WITH {CTE['rev']} SELECT movie_id, reviewer_id, review_time, score, "
                f"{sentiment_cols} AS sentiment FROM rev",
            files=8, key="movie_id", sort="movie_id"),
        "dim_movie": dict(
            sql=f"""WITH {CTE['rel']},
                stats AS (SELECT movie_id, count(*) AS n_reviews, avg(score) AS mean_score,
                                 sum(CASE WHEN sentiment >= 0.05 THEN 1 ELSE 0 END) AS n_positive
                          FROM fact_review GROUP BY movie_id),
                ver AS (SELECT movie_id, count(DISTINCT product_id) AS n_versions
                        FROM product_movie GROUP BY movie_id)
                SELECT m.movie_id, m.primary_title, lower(m.primary_title) AS title_lower, m.start_year,
                       m.genres, split(m.genres, ',') AS genre_list,
                       coalesce(v.n_versions, 0) AS n_versions, rel.d AS release_date,
                       year(rel.d) AS release_year, month(rel.d) AS release_month,
                       quarter(rel.d) AS release_quarter, date_format(rel.d, 'EEEE') AS release_weekday,
                       coalesce(s.n_reviews, 0) AS n_reviews, s.mean_score,
                       coalesce(s.n_positive, 0) AS n_positive
                FROM movie m LEFT JOIN ver v ON v.movie_id = m.movie_id
                LEFT JOIN rel ON rel.movie_id = m.movie_id LEFT JOIN stats s ON s.movie_id = m.movie_id""",
            files=1, sort="start_year"),
        "bridge_movie_person": dict(
            sql=f"WITH {CTE['mp']} SELECT movie_id, person_id, name, kind FROM mp",
            partition="kind", files=4, key="movie_id", sort="movie_id"),
        "bridge_movie_genre": dict(
            sql=f"WITH {CTE['mg']} SELECT mg.movie_id, mg.genre, d.n_reviews "
                f"FROM mg JOIN dim_movie d ON d.movie_id = mg.movie_id",
            partition="genre", files=4, key="movie_id"),
        "agg_person_movies": dict(
            sql="SELECT person_id, name, lower(name) AS name_lower, kind, count(*) AS movies "
                "FROM bridge_movie_person GROUP BY person_id, name, kind",
            partition="kind", files=2, key="name_lower", sort="name_lower"),
        "agg_person_participation": dict(
            sql="SELECT p.person_id, p.canonical_name AS name, lower(p.canonical_name) AS name_lower, "
                "count(DISTINCT m.movie_id) AS movies FROM person p "
                "JOIN movie_person m ON m.person_id = p.person_id GROUP BY 1, 2, 3",
            files=1, sort="name_lower"),
        "agg_actor_pair": dict(
            sql="SELECT a.person_id AS p1, a.name AS name_1, b.person_id AS p2, b.name AS name_2, "
                "count(*) AS n_movies FROM bridge_movie_person a JOIN bridge_movie_person b "
                "ON a.movie_id = b.movie_id AND a.person_id < b.person_id "
                "WHERE a.kind = 'actor' AND b.kind = 'actor' GROUP BY 1, 2, 3, 4",
            files=4),
        "agg_director_actor": dict(
            sql="SELECT d.person_id AS director_id, d.name AS director_name, a.person_id AS actor_id, "
                "a.name AS actor_name, count(*) AS n_movies FROM bridge_movie_person d "
                "JOIN bridge_movie_person a ON a.movie_id = d.movie_id AND d.person_id <> a.person_id "
                "WHERE d.kind = 'director' AND a.kind = 'actor' GROUP BY 1, 2, 3, 4",
            files=2),
        # only movies with at least one review count, as in the baseline (inner join with the review counts)
        "agg_genre_actor_pair": dict(
            sql="SELECT g.genre, a.person_id AS p1, a.name AS name_1, b.person_id AS p2, b.name AS name_2, "
                "sum(g.n_reviews) AS reviews FROM bridge_movie_person a JOIN bridge_movie_person b "
                "ON a.movie_id = b.movie_id AND a.person_id < b.person_id "
                "JOIN bridge_movie_genre g ON g.movie_id = a.movie_id AND g.n_reviews > 0 "
                "WHERE a.kind = 'actor' AND b.kind = 'actor' GROUP BY 1, 2, 3, 4, 5",
            partition="genre", files=8, key="p1"),
        "agg_genre_actor_trio": dict(
            sql="SELECT g.genre, a.person_id AS p1, a.name AS name_1, b.person_id AS p2, b.name AS name_2, "
                "c.person_id AS p3, c.name AS name_3, sum(g.n_reviews) AS reviews "
                "FROM bridge_movie_person a JOIN bridge_movie_person b "
                "ON a.movie_id = b.movie_id AND a.person_id < b.person_id "
                "JOIN bridge_movie_person c ON c.movie_id = a.movie_id AND b.person_id < c.person_id "
                "JOIN bridge_movie_genre g ON g.movie_id = a.movie_id AND g.n_reviews > 0 "
                "WHERE a.kind = 'actor' AND b.kind = 'actor' AND c.kind = 'actor' "
                "GROUP BY 1, 2, 3, 4, 5, 6, 7",
            partition="genre", files=8, key="p1"),
    }


def build_table(spark, name, spec, out_dir):
    start = time.perf_counter()
    df = spark.sql(spec["sql"])
    part, key = spec.get("partition"), spec.get("key")
    cols = [c for c in (part, key) if c]
    df = df.repartition(spec["files"], *cols) if cols else df.coalesce(spec["files"])
    if spec.get("sort"):
        df = df.sortWithinPartitions(spec["sort"])
    path = os.path.join(out_dir, name)
    writer = df.write.mode("overwrite").option("compression", "snappy")
    if part:
        writer = writer.partitionBy(part)
    writer.parquet(path)
    spark.read.parquet(path).createOrReplaceTempView(name)      # later tables read this one
    return {"table": name, "rows": spark.table(name).count(), "size_mb": folder_mb(path),
            "seconds": round(time.perf_counter() - start, 1), "partitioned_by": part,
            "files_requested": spec["files"], "sorted_by": spec.get("sort")}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", help="comma-separated table names (their inputs must already exist)")
    ap.add_argument("--out", default=OPTIMIZED)
    args = ap.parse_args()
    preflight()

    specs = definitions()
    names = args.only.split(",") if args.only else list(specs)
    bad = [n for n in names if n not in specs]
    if bad:
        sys.exit(f"Unknown tables: {bad}. Valid: {list(specs)}")

    spark = get_spark("optimize")
    # Builders read the original CTEs directly. Eagerly caching every long-text
    # review first duplicates the work and can exhaust a small local JVM heap.
    queries.setup(spark, "baseline", warm=False)
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    os.makedirs(args.out, exist_ok=True)
    for t in specs:                       # make already-built tables visible when using --only
        if t not in names and os.path.isdir(os.path.join(args.out, t)):
            spark.read.parquet(os.path.join(args.out, t)).createOrReplaceTempView(t)

    report = {"built_at": datetime.now().isoformat(timespec="seconds"), "output_dir": args.out,
              "raw_warehouse_mb": folder_mb(WAREHOUSE), "tables": []}
    for name in names:
        print(f"building {name} ...", end=" ", flush=True)
        info = build_table(spark, name, specs[name], args.out)
        report["tables"].append(info)
        print(f"{info['rows']:,} rows, {info['size_mb']} MB, {info['seconds']} s")
    report["optimized_total_mb"] = round(sum(folder_mb(os.path.join(args.out, t)) for t in specs
                                             if os.path.isdir(os.path.join(args.out, t))), 2)
    os.makedirs(REPORT_DIR, exist_ok=True)
    path = os.path.join(REPORT_DIR, f"optimize_{datetime.now():%Y%m%d_%H%M%S}.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(f"\nRaw warehouse: {report['raw_warehouse_mb']} MB | optimized tables: "
          f"{report['optimized_total_mb']} MB\nReport: {path}")


if __name__ == "__main__":
    main()
