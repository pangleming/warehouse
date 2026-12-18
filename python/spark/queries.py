"""Application queries written in SparkSQL, in two versions that return the SAME rows:

  baseline   joins the raw warehouse tables at query time
  optimized  reads the tables built by optimize.py (denormalized, pre-aggregated, partitioned)

    python spark/queries.py --list
    python spark/queries.py movies_by_director director="Steven Spielberg"
    python spark/queries.py all --optimized          # needs: python spark/optimize.py

From other code:
    spark = get_spark(); setup(spark, "optimized")
    result = run(spark, "movies_by_genre", mode="optimized", genre="Drama")  # {"rows": [...], "ms": 12.3}

Definitions:
  movie year          IMDb start_year
  month/quarter/day   earliest release date among the movie's Amazon products (not the theatre premiere)
  version             distinct Amazon product (ASIN) linked to the movie
  review              counted once per movie, even if Amazon repeats it across editions
  positive review     VADER compound score >= 0.05 on summary + text
"""
import sys
import time

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from common import get_spark, register_optimized, register_tables

# Reusable building blocks (CTEs). optimize.py reuses them so both versions share one definition.
CTE = {
    # one row per movie, person and role group (the source can repeat directors)
    "mp": """mp AS (
        SELECT DISTINCT m.movie_id, m.person_id, p.canonical_name AS name,
               CASE WHEN m.role = 'director' THEN 'director' ELSE 'actor' END AS kind
        FROM movie_person m JOIN person p ON p.person_id = m.person_id
        WHERE m.role IN ('director', 'actor', 'actress'))""",
    "rel": """rel AS (
        SELECT pm.movie_id, min(coalesce(
                 to_date(trim(p.release_date_raw), 'MMMM d, yyyy'),
                 to_date(trim(p.release_date_raw), 'MMM d, yyyy'),
                 to_date(trim(p.release_date_raw), 'd MMMM yyyy'),
                 to_date(trim(p.release_date_raw), 'yyyy-MM-dd'))) AS d
        FROM product_movie pm JOIN product p ON p.product_id = pm.product_id
        GROUP BY pm.movie_id)""",
    "mg": """mg AS (
        SELECT movie_id, explode(split(genres, ',')) AS genre FROM movie)""",
    "rev": """rev AS (
        SELECT DISTINCT pm.movie_id, r.reviewer_id, r.review_time, r.score,
               r.summary, r.review_text
        FROM review r
        JOIN (SELECT DISTINCT product_id, movie_id FROM product_movie) pm
          ON pm.product_id = r.product_id)""",
    "cast_": """cast_ AS (
        SELECT movie_id, person_id, name FROM mp WHERE kind = 'actor')""",
}

QUERIES = {}


def query(name, category, ctes, sql, optimized):
    prefix = "WITH " + ",\n".join(CTE[c] for c in ctes) + "\n" if ctes else ""
    QUERIES[name] = {"category": category, "sql": prefix + sql, "optimized_sql": optimized}


# 1. Time ----------------------------------------------------------------------------------------
query("movies_by_year", "time", [],
      "SELECT count(*) AS movies FROM movie WHERE start_year = :year",
      "SELECT count(*) AS movies FROM dim_movie WHERE start_year = :year")
query("releases_by_month", "time", ["rel"], """
      SELECT quarter(d) AS quarter, month(d) AS month, count(*) AS movies
      FROM rel WHERE year(d) = :year GROUP BY 1, 2 ORDER BY 2""", """
      SELECT release_quarter AS quarter, release_month AS month, count(*) AS movies
      FROM dim_movie WHERE release_year = :year GROUP BY 1, 2 ORDER BY 2""")
query("releases_by_quarter", "time", ["rel"], """
      SELECT quarter(d) AS quarter, count(*) AS movies
      FROM rel WHERE year(d) = :year GROUP BY 1 ORDER BY 1""", """
      SELECT release_quarter AS quarter, count(*) AS movies
      FROM dim_movie WHERE release_year = :year GROUP BY 1 ORDER BY 1""")
query("releases_by_weekday", "time", ["rel"],
      "SELECT count(*) AS movies FROM rel WHERE date_format(d, 'EEEE') = :weekday",
      "SELECT count(*) AS movies FROM dim_movie WHERE release_weekday = :weekday")

# 2. Title ---------------------------------------------------------------------------------------
query("versions_by_title", "title", [], """
      SELECT m.movie_id, m.primary_title, m.start_year,
             count(DISTINCT pm.product_id) AS versions
      FROM movie m LEFT JOIN product_movie pm ON pm.movie_id = m.movie_id
      WHERE instr(lower(m.primary_title), lower(:title)) > 0
      GROUP BY 1, 2, 3 ORDER BY 3, 1""", """
      SELECT movie_id, primary_title, start_year, n_versions AS versions
      FROM dim_movie WHERE instr(title_lower, lower(:title)) > 0
      ORDER BY start_year, movie_id""")

# 3. Director / 4. Actor -------------------------------------------------------------------------
for kind in ("director", "actor"):
    query(f"movies_by_{kind}", kind, ["mp"], f"""
          SELECT person_id, name, count(*) AS movies FROM mp
          WHERE kind = '{kind}' AND lower(name) = lower(:{kind})
          GROUP BY 1, 2 ORDER BY 1""", f"""
          SELECT person_id, name, movies FROM agg_person_movies
          WHERE kind = '{kind}' AND name_lower = lower(:{kind}) ORDER BY 1""")
query("movies_participated", "actor", [], """
      SELECT p.person_id, p.canonical_name AS name, count(DISTINCT m.movie_id) AS movies
      FROM person p JOIN movie_person m ON m.person_id = p.person_id
      WHERE lower(p.canonical_name) = lower(:actor)
      GROUP BY 1, 2 ORDER BY 1""", """
      SELECT person_id, name, movies FROM agg_person_participation
      WHERE name_lower = lower(:actor) ORDER BY 1""")

# 5 and 8. Collaborations ------------------------------------------------------------------------
query("top_actor_pairs", "collaboration", ["mp", "cast_"], """
      SELECT a.name AS actor_1, b.name AS actor_2, count(*) AS movies
      FROM cast_ a JOIN cast_ b ON a.movie_id = b.movie_id AND a.person_id < b.person_id
      GROUP BY a.person_id, b.person_id, a.name, b.name
      ORDER BY movies DESC, a.person_id, b.person_id LIMIT 20""", """
      SELECT name_1 AS actor_1, name_2 AS actor_2, n_movies AS movies FROM agg_actor_pair
      ORDER BY movies DESC, p1, p2 LIMIT 20""")
query("top_director_actor", "collaboration", ["mp"], """
      SELECT d.name AS director, a.name AS actor, count(*) AS movies
      FROM mp d JOIN mp a ON d.movie_id = a.movie_id
      WHERE d.kind = 'director' AND a.kind = 'actor' AND d.person_id <> a.person_id
      GROUP BY d.person_id, a.person_id, d.name, a.name
      ORDER BY movies DESC, d.person_id, a.person_id LIMIT 20""", """
      SELECT director_name AS director, actor_name AS actor, n_movies AS movies FROM agg_director_actor
      ORDER BY movies DESC, director_id, actor_id LIMIT 20""")
query("genre_top_pair", "collaboration", ["mp", "cast_", "mg", "rev"], """
      , n AS (SELECT movie_id, count(*) AS reviews FROM rev GROUP BY movie_id)
      SELECT a.name AS actor_1, b.name AS actor_2, sum(n.reviews) AS reviews
      FROM cast_ a
      JOIN cast_ b ON a.movie_id = b.movie_id AND a.person_id < b.person_id
      JOIN mg ON mg.movie_id = a.movie_id
      JOIN n ON n.movie_id = a.movie_id
      WHERE mg.genre = :genre
      GROUP BY a.person_id, b.person_id, a.name, b.name
      ORDER BY reviews DESC, a.person_id, b.person_id LIMIT 10""", """
      SELECT name_1 AS actor_1, name_2 AS actor_2, reviews FROM agg_genre_actor_pair
      WHERE genre = :genre ORDER BY reviews DESC, p1, p2 LIMIT 10""")
query("genre_top_trio", "collaboration", ["mp", "cast_", "mg", "rev"], """
      , n AS (SELECT movie_id, count(*) AS reviews FROM rev GROUP BY movie_id)
      SELECT a.name AS actor_1, b.name AS actor_2, c.name AS actor_3, sum(n.reviews) AS reviews
      FROM cast_ a
      JOIN cast_ b ON a.movie_id = b.movie_id AND a.person_id < b.person_id
      JOIN cast_ c ON a.movie_id = c.movie_id AND b.person_id < c.person_id
      JOIN mg ON mg.movie_id = a.movie_id
      JOIN n ON n.movie_id = a.movie_id
      WHERE mg.genre = :genre
      GROUP BY a.person_id, b.person_id, c.person_id, a.name, b.name, c.name
      ORDER BY reviews DESC, a.person_id, b.person_id, c.person_id LIMIT 10""", """
      SELECT name_1 AS actor_1, name_2 AS actor_2, name_3 AS actor_3, reviews FROM agg_genre_actor_trio
      WHERE genre = :genre ORDER BY reviews DESC, p1, p2, p3 LIMIT 10""")

# 6. Genre ---------------------------------------------------------------------------------------
query("movies_by_genre", "genre", ["mg"],
      "SELECT count(*) AS movies FROM mg WHERE genre = :genre",
      "SELECT count(*) AS movies FROM bridge_movie_genre WHERE genre = :genre")
query("genre_distribution", "genre", ["mg"], """
      SELECT genre, count(*) AS movies FROM mg WHERE genre IS NOT NULL
      GROUP BY genre ORDER BY movies DESC, genre""", """
      SELECT genre, count(*) AS movies FROM bridge_movie_genre WHERE genre IS NOT NULL
      GROUP BY genre ORDER BY movies DESC, genre""")

# 7. Reviews -------------------------------------------------------------------------------------
query("movies_rated_above", "reviews", ["rev"], """
      SELECT count(*) AS movies FROM (
        SELECT movie_id FROM rev GROUP BY movie_id HAVING avg(score) > :score)""",
      "SELECT count(*) AS movies FROM dim_movie WHERE mean_score > :score")
query("movies_positive_reviews", "reviews", ["rev"], """
      SELECT count(*) AS movies FROM (
        SELECT movie_id FROM rev GROUP BY movie_id
        HAVING avg(CASE WHEN sentiment(concat_ws('. ', summary, review_text)) >= 0.05
                        THEN 1 ELSE 0 END) >= :ratio)""",
      "SELECT count(*) AS movies FROM dim_movie WHERE n_reviews > 0 AND n_positive / n_reviews >= :ratio")

# 9. Combined ------------------------------------------------------------------------------------
query("genre_year_score", "combined", ["rev"], """
      SELECT m.movie_id, m.primary_title, m.start_year,
             round(avg(r.score), 3) AS avg_score, count(*) AS reviews
      FROM movie m JOIN rev r ON r.movie_id = m.movie_id
      WHERE array_contains(split(m.genres, ','), :genre) AND m.start_year >= :year
      GROUP BY 1, 2, 3 HAVING avg(r.score) > :score
      ORDER BY avg_score DESC, reviews DESC, movie_id LIMIT 50""", """
      SELECT movie_id, primary_title, start_year, round(mean_score, 3) AS avg_score, n_reviews AS reviews
      FROM dim_movie
      WHERE array_contains(genre_list, :genre) AND start_year >= :year AND mean_score > :score
      ORDER BY avg_score DESC, reviews DESC, movie_id LIMIT 50""")

DEFAULTS = {"year": 2000, "weekday": "Tuesday", "title": "Harry Potter",
            "director": "Steven Spielberg", "actor": "Tom Hanks", "genre": "Action",
            "score": 3.0, "ratio": 0.5}


@F.pandas_udf(returnType=DoubleType())
def _sentiment(text: pd.Series) -> pd.Series:
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
    analyzer = SentimentIntensityAnalyzer()
    return text.map(lambda t: analyzer.polarity_scores(t[:2000])["compound"])


def setup(spark, mode="baseline"):
    """Register the raw tables (always) and the optimized ones when mode == 'optimized'."""
    register_tables(spark)
    spark.udf.register("sentiment", _sentiment)
    if mode == "optimized":
        register_optimized(spark)


def run(spark, name, mode="baseline", **params):
    """Run one query and return its rows and elapsed time in milliseconds."""
    entry = QUERIES[name]
    sql = entry["optimized_sql"] if mode == "optimized" else entry["sql"]
    args = {k: v for k, v in {**DEFAULTS, **params}.items() if f":{k}" in sql}
    start = time.perf_counter()
    rows = [row.asDict() for row in spark.sql(sql, args=args).collect()]
    return {"rows": rows, "ms": (time.perf_counter() - start) * 1000}


def main(argv):
    mode = "optimized" if "--optimized" in argv else "baseline"
    argv = [a for a in argv if a != "--optimized"]
    if not argv or argv[0] == "--list":
        for name, q in QUERIES.items():
            used = [k for k in DEFAULTS if f":{k}" in q["sql"]]
            print(f"{name:26s}{q['category']:15s}{', '.join(used)}")
        return
    params = dict(a.split("=", 1) for a in argv[1:])
    for key in params:
        params[key] = type(DEFAULTS[key])(params[key])
    names = list(QUERIES) if argv[0] == "all" else [argv[0]]
    spark = get_spark()
    setup(spark, mode)
    for name in names:
        result = run(spark, name, mode, **params)
        print(f"\n== {name} [{mode}]: {len(result['rows'])} rows, {result['ms']:.0f} ms")
        for row in result["rows"][:20]:
            print("  ", row)


if __name__ == "__main__":
    main(sys.argv[1:])
