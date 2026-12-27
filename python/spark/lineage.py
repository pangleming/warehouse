"""Data lineage queries (SparkSQL).

    python spark/lineage.py --list
    python spark/lineage.py all
    python spark/lineage.py franchise_movies franchise="Harry Potter"
    python spark/lineage.py all --out evidence/lineage_results.json     # keep the answers (rows), not only timings

What the warehouse tables can tell us about lineage:
  review_mapping   raw review blocks -> logical reviews (duplicates merged)
  merge_decision   one row per Amazon page: accept / ambiguous / reject, with rule and evidence
  product_movie    which Amazon pages (ASIN) were consolidated into each movie
  field_assertion / field_selection   every candidate value per field, and the one chosen
  source_record    snapshot (HTML file + hash) behind a page, when it was registered

The warehouse does NOT contain pages classified as non-movie. For the exact figure, put the
classification output in data/full/out/classification.csv (or set CLASSIFICATION_CSV). Queries that
need it are skipped when the file is missing; the others give a proxy (see non_movie_asins).
Expected columns: asin, title, decision, negative_flags.
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

from common import ROOT, get_spark, register_tables

CLASSIFICATION = os.environ.get("CLASSIFICATION_CSV") or os.path.join(
    ROOT, "data", "full", "out", "classification.csv")

LINEAGE = {}


def lineage(name, question, sql, requires=None):
    LINEAGE[name] = {"category": "lineage", "question": question, "sql": sql, "requires": requires}


# ---- A. How much non-movie data did we identify? -------------------------------------------------
lineage("review_funnel", "How many records survive each ETL stage (reviews and pages)?", """
    SELECT 1 AS step, 'raw review blocks read' AS stage, count(*) AS n FROM review_mapping
    UNION ALL SELECT 2, 'logical reviews (duplicate blocks merged)', count(*) FROM review
    UNION ALL SELECT 3, 'reviews of ASINs with a product page in the warehouse', count(*)
      FROM review r JOIN product p ON p.product_id = r.product_id
    UNION ALL SELECT 4, 'reviews of ASINs matched to a movie', count(*)
      FROM review r WHERE r.product_id IN (SELECT product_id FROM product_movie)
    UNION ALL SELECT 5, 'unique reviews per movie (repeats across editions counted once)', count(*)
      FROM (SELECT DISTINCT pm.movie_id, r.reviewer_id, r.review_time, r.score, r.summary, r.review_text
            FROM review r JOIN (SELECT DISTINCT product_id, movie_id FROM product_movie) pm
              ON pm.product_id = r.product_id)
    UNION ALL SELECT 6, 'Amazon pages in product', count(*) FROM product
    UNION ALL SELECT 7, 'pages matched to a movie', count(DISTINCT product_id) FROM product_movie
    ORDER BY step""")

lineage("non_movie_asins",
        "How many reviews belong to ASINs that never became a movie page (non-movie or not crawled)?", """
    SELECT count(DISTINCT r.product_id) AS asins, count(*) AS reviews,
           round(100 * count(*) / (SELECT count(*) FROM review), 2) AS pct_of_reviews
    FROM review r LEFT ANTI JOIN product p ON p.product_id = r.product_id""")

lineage("page_decisions", "How many movie-looking pages were accepted, ambiguous or rejected?", """
    SELECT decision, count(*) AS pages FROM merge_decision
    WHERE entity_type = 'product_movie' GROUP BY 1 ORDER BY pages DESC""")

lineage("rejection_reasons", "Why were pages rejected or left ambiguous?", """
    SELECT decision, rule AS reason, count(*) AS pages FROM merge_decision
    WHERE decision IN ('reject', 'ambiguous') GROUP BY 1, 2 ORDER BY pages DESC LIMIT 20""")

lineage("non_movie_classified", "Exact count of pages classified as non-movie (needs classification.csv).", """
    SELECT decision, count(*) AS pages FROM classification GROUP BY 1 ORDER BY pages DESC""",
        requires="classification")

lineage("non_movie_reasons", "Which rules flagged pages as non-movie (needs classification.csv).", """
    SELECT flag, count(*) AS pages FROM (
      SELECT explode(split(negative_flags, '; ')) AS flag FROM classification WHERE decision = 'non_movie')
    WHERE flag <> '' GROUP BY 1 ORDER BY pages DESC LIMIT 20""", requires="classification")

lineage("reviews_by_origin", "Reviews split by what we decided about their page (needs classification.csv).", """
    SELECT coalesce(c.decision, 'not_classified') AS page_decision, count(*) AS reviews
    FROM review r LEFT JOIN classification c ON c.asin = r.product_id
    GROUP BY 1 ORDER BY reviews DESC""", requires="classification")

# ---- B. Franchise lineage (default: Harry Potter) ------------------------------------------------
FRANCHISE_MOVIES = """
    SELECT movie_id, primary_title, start_year FROM movie
    WHERE title_type = 'movie' AND lower(primary_title) LIKE concat(lower(:franchise), '%')"""

lineage("franchise_summary", "How many movies, versions and web pages did we find for the franchise?", f"""
    SELECT count(DISTINCT f.movie_id) AS movies,
           count(DISTINCT pm.product_id) AS versions_pages,
           count(DISTINCT p.source_record_id) AS pages_with_snapshot
    FROM ({FRANCHISE_MOVIES}) f
    LEFT JOIN product_movie pm ON pm.movie_id = f.movie_id
    LEFT JOIN product p ON p.product_id = pm.product_id""")

lineage("franchise_movies", "For each franchise movie: versions, pages and reviews before/after merging.", f"""
    SELECT f.start_year, f.primary_title, f.movie_id,
           count(DISTINCT pm.product_id) AS versions_pages,
           count(DISTINCT p.source_record_id) AS pages_with_snapshot,
           count(DISTINCT r.review_id) AS reviews_on_pages,
           count(DISTINCT CASE WHEN r.review_id IS NOT NULL THEN
               concat_ws('|', r.reviewer_id, r.review_time, r.score, r.summary, r.review_text) END) AS unique_reviews
    FROM ({FRANCHISE_MOVIES}) f
    LEFT JOIN product_movie pm ON pm.movie_id = f.movie_id
    LEFT JOIN product p ON p.product_id = pm.product_id
    LEFT JOIN review r ON r.product_id = pm.product_id
    GROUP BY 1, 2, 3 ORDER BY 1, 3""")

lineage("movie_pages", "Which different pages (ASIN + snapshot) were consolidated into this movie?", """
    SELECT pm.product_id AS asin, p.title, p.media_format, pm.match_confidence, pm.match_basis,
           s.source_uri, s.snapshot_hash, s.fetched_at
    FROM product_movie pm
    LEFT JOIN product p ON p.product_id = pm.product_id
    LEFT JOIN source_record s ON s.source_record_id = p.source_record_id
    WHERE pm.movie_id = :movie_id
    ORDER BY pm.product_id""")

lineage("franchise_unmerged_pages", "Franchise pages that were NOT merged into any movie, and why.", """
    SELECT p.product_id AS asin, p.title, d.decision, d.rule AS reason
    FROM product p
    LEFT JOIN merge_decision d ON d.source_entity_id = p.product_id
    WHERE lower(p.title) LIKE concat('%', lower(:franchise), '%')
      AND p.product_id NOT IN (SELECT product_id FROM product_movie)
    ORDER BY 1""")

# ---- C. Field-level provenance (where does each final value come from?) --------------------------
lineage("field_provenance", "Candidates and chosen value of every field of the first franchise movie.", f"""
    SELECT f.primary_title, a.field_name, a.source_type, a.candidate_value, a.extract_rule,
           a.confidence, a.quality_status, (a.assertion_id = s.chosen_assertion_id) AS chosen,
           s.selection_rule, a.source_record_id
    FROM (SELECT * FROM ({FRANCHISE_MOVIES}) ORDER BY start_year, movie_id LIMIT 1) f
    JOIN field_assertion a ON a.entity_type = 'movie' AND a.entity_id = f.movie_id
    LEFT JOIN field_selection s ON s.entity_type = a.entity_type AND s.entity_id = a.entity_id
                               AND s.field_name = a.field_name
    ORDER BY a.field_name, a.source_type""")

lineage("selection_rules", "Which selection rule chose each final value (IMDb preferred, or a single candidate)?", """
    SELECT field_name, selection_rule, count(*) AS movies FROM field_selection
    WHERE entity_type = 'movie' GROUP BY 1, 2 ORDER BY 1, movies DESC""")

lineage("field_conflicts", "How often do the IMDb and Amazon candidate strings differ per field? (a signal, not an error rate)", """
    SELECT field_name, count(*) AS movies_with_two_sources,
           sum(CASE WHEN imdb <> amazon THEN 1 ELSE 0 END) AS disagree,
           round(100 * sum(CASE WHEN imdb <> amazon THEN 1 ELSE 0 END) / count(*), 2) AS pct_disagree
    FROM (SELECT entity_id, field_name,
                 max(CASE WHEN source_type = 'imdb_tsv' THEN lower(trim(candidate_value)) END) AS imdb,
                 max(CASE WHEN source_type = 'amazon_page' THEN lower(trim(candidate_value)) END) AS amazon
          FROM field_assertion WHERE entity_type = 'movie' GROUP BY 1, 2)
    WHERE imdb IS NOT NULL AND amazon IS NOT NULL GROUP BY 1 ORDER BY pct_disagree DESC""")

from lineage_extra import install
install(lineage)

from lineage_optimized import install as install_optimized
install_optimized(LINEAGE,FRANCHISE_MOVIES)

OPTIMIZED_FUNNEL = LINEAGE['review_funnel']['sql'].replace('      FROM (SELECT DISTINCT pm.movie_id, r.reviewer_id, r.review_time, r.score, r.summary, r.review_text\n            FROM review r JOIN (SELECT DISTINCT product_id, movie_id FROM product_movie) pm\n              ON pm.product_id = r.product_id)', ' FROM fact_review')

DEFAULTS = {"franchise": "Harry Potter", "limit":50}


def setup(spark, classification=CLASSIFICATION):
    register_tables(spark)
    if os.path.exists(classification):
        (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
         .csv(classification).createOrReplaceTempView("classification"))


def run(spark, name, **params):
    """Return {rows, ms}, or {skipped: reason} when a required input is missing."""
    entry = LINEAGE[name]
    if entry["requires"] and not spark.catalog.tableExists(entry["requires"]):
        return {"skipped": f"needs {entry['requires']}.csv ({CLASSIFICATION})", "rows": [], "ms": 0}
    mode=params.pop('mode','baseline')
    sql = (OPTIMIZED_FUNNEL if name=='review_funnel' else entry.get('optimized_sql',entry['sql'])) if mode=='optimized' else entry['sql']
    args = {k: v for k, v in {**DEFAULTS, **params}.items() if f":{k}" in sql}
    start = time.perf_counter()
    rows = [r.asDict() for r in spark.sql(sql, args=args).collect()]
    return {"rows": rows, "ms": (time.perf_counter() - start) * 1000}


def main(argv):
    argv = list(argv)
    out = None
    if "--out" in argv:
        i = argv.index("--out")
        out = argv[i + 1]
        del argv[i:i + 2]
    if not argv or argv[0] == "--list":
        for name, q in LINEAGE.items():
            print(f"{name:30s}{q['question']}")
        return
    params = dict(a.split("=", 1) for a in argv[1:])
    spark = get_spark("lineage")
    setup(spark)
    saved = {}
    for name in (LINEAGE if argv[0] == "all" else [argv[0]]):
        res = run(spark, name, **params)
        print(f"\n== {name}: {LINEAGE[name]['question']}")
        saved[name] = {"question": LINEAGE[name]["question"], **res}
        if "skipped" in res:
            print("   SKIPPED:", res["skipped"])
            continue
        print(f"   {len(res['rows'])} rows, {res['ms']:.0f} ms")
        for row in res["rows"][:25]:
            print("  ", row)
    if out:
        os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
        doc = {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
               "params": params, "classification_csv": CLASSIFICATION if spark.catalog.tableExists("classification") else None,
               "results": saved}
        with open(out, "w", encoding="utf-8") as f:
            json.dump(doc, f, indent=2, ensure_ascii=False, default=str)
        print("\nSaved:", out)


if __name__ == "__main__":
    main(sys.argv[1:])