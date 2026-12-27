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
import os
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
    # 预热版：同样的 CTE 改读 setup() 里物化并缓存的临时视图，避免每条查询重算 DISTINCT/join
    warm = "WITH " + ",\n".join(f"{c} AS (SELECT * FROM warm_{c})" for c in ctes) + "\n" if ctes else ""
    QUERIES[name] = {"category": category, "sql": prefix + sql,
                     "warm_sql": warm + sql, "optimized_sql": optimized}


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

# 11. 补齐统一查询清单（T/M/D/A/G/V/C 类）新增的查询 -----------------------------------------
# 这些查询只有 baseline 版本（optimized_sql 为空串，run() 会自动回退到 baseline SQL）。
query("movies_by_year_all", "time", [],
      "SELECT start_year AS year, count(*) AS movies FROM movie WHERE start_year IS NOT NULL "
      "GROUP BY 1 ORDER BY 1 LIMIT :limit", "")
query("movies_list_by_year", "time", [],
      "SELECT movie_id, primary_title AS title, start_year AS year FROM movie "
      "WHERE start_year = :year ORDER BY title, movie_id LIMIT :limit", "")
query("rating_by_year", "time", [],
      "SELECT start_year AS year, count(*) AS movies, round(avg(imdb_rating), 3) AS average_imdb_rating "
      "FROM movie WHERE start_year IS NOT NULL AND imdb_rating IS NOT NULL "
      "GROUP BY 1 ORDER BY 1 LIMIT :limit", "")
query("review_trend", "time", ["rev"],
      "SELECT year(from_unixtime(review_time)) AS year, count(*) AS reviews FROM rev "
      "WHERE review_time IS NOT NULL AND review_time>=unix_timestamp(:date_from,'yyyy-MM-dd') AND review_time<unix_timestamp(:date_to,'yyyy-MM-dd') GROUP BY 1 ORDER BY 1 LIMIT :limit", "")

query("editions_by_movie", "title", [],
      """SELECT p.product_id AS asin, p.title, p.media_format AS format, p.release_date_raw,
             pm.match_confidence
      FROM product_movie pm JOIN product p ON p.product_id = pm.product_id
      WHERE pm.movie_id = :movie_id ORDER BY asin LIMIT :limit""", "")
query("movie_rating", "title", ["rev"],
      """SELECT m.movie_id, count(r.movie_id) AS logical_review_count,
             count(r.score) AS score_count, round(coalesce(avg(r.score), 0), 3) AS average_score
      FROM movie m LEFT JOIN rev r ON r.movie_id = m.movie_id
      WHERE m.movie_id = :movie_id GROUP BY 1 LIMIT :limit""", "")
query("movie_profile", "title", [],
      """SELECT m.movie_id, m.primary_title AS title, m.original_title, m.start_year AS year,
             m.runtime_minutes, m.title_type, m.imdb_rating, m.genres,
             count(DISTINCT pm.product_id) AS version_count
      FROM movie m LEFT JOIN product_movie pm ON pm.movie_id = m.movie_id
      WHERE m.movie_id = :movie_id
      GROUP BY m.movie_id, m.primary_title, m.original_title, m.start_year, m.runtime_minutes,
               m.title_type, m.imdb_rating, m.genres LIMIT :limit""", "")
query("movie_people", "title", [],
      """SELECT p.person_id, p.canonical_name AS name, m.role, m.signing_order
      FROM movie_person m JOIN person p ON p.person_id = m.person_id
      WHERE m.movie_id = :movie_id AND m.role IN ('director', 'actor', 'actress')
      ORDER BY CASE WHEN m.role = 'director' THEN 0 ELSE 1 END, m.signing_order, p.person_id
      LIMIT :limit""", "")
query("movie_people_count", "title", [],
      """SELECT movie_id,
             count(DISTINCT CASE WHEN role IN ('actor', 'actress') THEN person_id END) AS actor_count,
             count(DISTINCT CASE WHEN role = 'director' THEN person_id END) AS director_count
      FROM movie_person WHERE movie_id = :movie_id GROUP BY movie_id LIMIT :limit""", "")

query("director_movie_list", "director", ["mp"],
      """SELECT m.movie_id, m.primary_title AS title, m.start_year AS year
      FROM mp JOIN movie m ON m.movie_id = mp.movie_id
      WHERE mp.kind = 'director' AND lower(mp.name) = lower(:director)
      ORDER BY year, title, m.movie_id LIMIT :limit""", "")
query("actor_movie_list", "actor", ["mp"],
      """SELECT m.movie_id, m.primary_title AS title, m.start_year AS year
      FROM mp JOIN movie m ON m.movie_id = mp.movie_id
      WHERE mp.kind = 'actor' AND lower(mp.name) = lower(:actor)
      ORDER BY year, title, m.movie_id LIMIT :limit""", "")
query("person_genres", "actor", ["mg"],
      """SELECT mg.genre, count(DISTINCT m.movie_id) AS movies
      FROM movie_person mp JOIN person p ON p.person_id = mp.person_id
      JOIN movie m ON m.movie_id = mp.movie_id JOIN mg ON mg.movie_id = m.movie_id
      WHERE lower(p.canonical_name) = lower(:actor)
      GROUP BY 1 ORDER BY movies DESC, genre LIMIT :limit""", "")
query("top_actors", "actor", ["mp"],
      """SELECT mp.person_id, mp.name, count(DISTINCT mp.movie_id) AS movies FROM mp
      WHERE mp.kind = 'actor' GROUP BY 1, 2 ORDER BY movies DESC, person_id LIMIT :limit""", "")
query("person_directors", "actor", ["mp"],
      """SELECT d.person_id AS director_id, d.name, count(DISTINCT d.movie_id) AS movies
      FROM mp a JOIN mp d ON d.movie_id = a.movie_id AND d.kind = 'director'
      WHERE a.kind = 'actor' AND lower(a.name) = lower(:actor)
      GROUP BY 1, 2 ORDER BY movies DESC, director_id LIMIT :limit""", "")
query("pair_movies", "collaboration", ["mp"],
      """SELECT m.movie_id, m.primary_title AS title, m.start_year AS year FROM movie m
      WHERE EXISTS (SELECT 1 FROM mp x WHERE x.movie_id = m.movie_id AND x.kind = 'actor'
                    AND lower(x.name) = lower(:actor))
        AND EXISTS (SELECT 1 FROM mp y WHERE y.movie_id = m.movie_id AND y.kind = 'actor'
                    AND lower(y.name) = lower(:actor2))
      ORDER BY year, title, m.movie_id LIMIT :limit""", "")
query("director_actor_movies", "collaboration", ["mp"],
      """SELECT m.movie_id, m.primary_title AS title, m.start_year AS year FROM movie m
      WHERE EXISTS (SELECT 1 FROM mp d WHERE d.movie_id = m.movie_id AND d.kind = 'director'
                    AND lower(d.name) = lower(:director))
        AND EXISTS (SELECT 1 FROM mp a WHERE a.movie_id = m.movie_id AND a.kind = 'actor'
                    AND lower(a.name) = lower(:actor))
      ORDER BY year, title, m.movie_id LIMIT :limit""", "")

query("genre_movie_list", "genre", ["mg"],
      """SELECT m.movie_id, m.primary_title AS title, m.start_year AS year
      FROM mg JOIN movie m ON m.movie_id = mg.movie_id WHERE mg.genre = :genre
      ORDER BY year, title, m.movie_id LIMIT :limit""", "")
query("genre_stats", "genre", ["mg"],
      """SELECT mg.genre, count(DISTINCT m.movie_id) AS movies,
             round(avg(m.imdb_rating), 3) AS average_imdb_rating,
             round(avg(m.runtime_minutes), 1) AS average_runtime_minutes
      FROM mg JOIN movie m ON m.movie_id = mg.movie_id
      GROUP BY 1 ORDER BY movies DESC, genre LIMIT :limit""", "")
query("genre_top_movies", "genre", ["mg", "rev"],
      """SELECT m.movie_id, m.primary_title AS title, m.start_year AS year, count(*) AS reviews
      FROM rev JOIN mg ON mg.movie_id = rev.movie_id JOIN movie m ON m.movie_id = rev.movie_id
      WHERE mg.genre = :genre
      GROUP BY 1, 2, 3 ORDER BY reviews DESC, m.movie_id LIMIT :limit""", "")
query("genre_year_range", "genre", ["mg"],
      """SELECT m.movie_id, m.primary_title AS title, m.start_year AS year
      FROM mg JOIN movie m ON m.movie_id = mg.movie_id
      WHERE mg.genre = :genre AND m.start_year BETWEEN :year_from AND :year_to
      ORDER BY year, title, m.movie_id LIMIT :limit""", "")
query("top_movies_by_reviews", "review", ["rev"],
      """SELECT m.movie_id, m.primary_title AS title, m.start_year AS year, count(*) AS reviews,
             round(avg(r.score), 3) AS average_score
      FROM rev r JOIN movie m ON m.movie_id = r.movie_id
      GROUP BY 1, 2, 3 ORDER BY reviews DESC, m.movie_id LIMIT :limit""", "")
query("movies_high_score", "review", ["rev"],
      """SELECT count(DISTINCT movie_id) AS movies FROM rev WHERE score >= 4""", "")
query("person_avg_rating", "person", ["mp"],
      """SELECT mp.person_id, mp.name, count(DISTINCT mp.movie_id) AS movies,
             round(avg(m.imdb_rating), 3) AS average_imdb_rating
      FROM mp JOIN movie m ON m.movie_id = mp.movie_id
      WHERE lower(mp.name) = lower(:name) AND m.imdb_rating IS NOT NULL
      GROUP BY 1, 2 LIMIT :limit""", "")
query("top_directors", "person", ["mp"],
      """SELECT mp.person_id, mp.name, count(DISTINCT mp.movie_id) AS movies FROM mp
      WHERE mp.kind = 'director' GROUP BY 1, 2 ORDER BY movies DESC, person_id LIMIT :limit""", "")
query("director_partners", "person", ["mp"],
      """SELECT a.person_id, a.name, count(DISTINCT a.movie_id) AS movies
      FROM mp d JOIN mp a ON a.movie_id = d.movie_id AND a.kind = 'actor'
      WHERE d.kind = 'director' AND lower(d.name) = lower(:director)
      GROUP BY 1, 2 ORDER BY movies DESC, person_id LIMIT :limit""", "")
query("director_genre_movies", "genre", ["mp", "mg"],
      """SELECT m.movie_id, m.primary_title AS title, m.start_year AS year, m.imdb_rating
      FROM mp d JOIN movie m ON m.movie_id = d.movie_id JOIN mg ON mg.movie_id = m.movie_id
      WHERE d.kind = 'director' AND lower(d.name) = lower(:director) AND mg.genre = :genre
      ORDER BY year, title, m.movie_id LIMIT :limit""", "")
query("genre_top_rated", "genre", ["mg"],
      """SELECT m.movie_id, m.primary_title AS title, m.start_year AS year, m.imdb_rating
      FROM mg JOIN movie m ON m.movie_id = mg.movie_id
      WHERE mg.genre = :genre AND m.imdb_rating IS NOT NULL
      ORDER BY m.imdb_rating DESC, m.movie_id LIMIT :limit""", "")
query("movie_filters", "review", ["rev", "mg"],
      """SELECT * FROM (
             SELECT m.movie_id, m.primary_title AS title, m.start_year AS year,
                    count(*) AS logical_review_count, round(avg(r.score), 3) AS average_score
             FROM rev r JOIN movie m ON m.movie_id = r.movie_id
             JOIN mg ON mg.movie_id = m.movie_id
             WHERE mg.genre = :genre
             GROUP BY 1, 2, 3)
      WHERE logical_review_count >= :min_reviews AND average_score >= :min_score
      ORDER BY logical_review_count DESC, movie_id LIMIT :limit""", "")

# Same deduplicated review rows as rev, already built by optimize.py.
QUERIES["review_trend"]["optimized_sql"] = """SELECT year(from_unixtime(review_time)) AS year,
 count(*) AS reviews FROM fact_review WHERE review_time IS NOT NULL AND review_time>=unix_timestamp(:date_from,'yyyy-MM-dd') AND review_time<unix_timestamp(:date_to,'yyyy-MM-dd')
 GROUP BY 1 ORDER BY 1 LIMIT :limit"""
QUERIES["movie_rating"]["optimized_sql"] = """SELECT m.movie_id,
 count(r.movie_id) AS logical_review_count,count(r.score) AS score_count,
 round(coalesce(avg(r.score),0),3) AS average_score
 FROM movie m LEFT JOIN fact_review r ON r.movie_id=m.movie_id
 WHERE m.movie_id=:movie_id GROUP BY 1 LIMIT :limit"""
QUERIES["genre_top_movies"]["optimized_sql"] = """SELECT m.movie_id,m.primary_title AS title,
 m.start_year AS year,m.n_reviews AS reviews FROM dim_movie m
 WHERE array_contains(m.genre_list,:genre) AND m.n_reviews>0
 ORDER BY reviews DESC,m.movie_id LIMIT :limit"""
QUERIES["top_movies_by_reviews"]["optimized_sql"] = """SELECT movie_id,primary_title AS title,
 start_year AS year,n_reviews AS reviews,round(mean_score,3) AS average_score FROM dim_movie
 WHERE n_reviews>0 ORDER BY reviews DESC,movie_id LIMIT :limit"""
QUERIES["movies_high_score"]["optimized_sql"] = """SELECT count(DISTINCT movie_id) AS movies
 FROM fact_review WHERE score>=4"""
QUERIES["movie_filters"]["optimized_sql"] = """SELECT movie_id,primary_title AS title,
 start_year AS year,n_reviews AS logical_review_count,round(mean_score,3) AS average_score
 FROM dim_movie WHERE array_contains(genre_list,:genre) AND n_reviews>0
 AND n_reviews>=:min_reviews AND round(mean_score,3)>=:min_score
 ORDER BY logical_review_count DESC,movie_id LIMIT :limit"""

# COMMON_COMPARISON_V1
query('compare_years',"comparison",[],"SELECT start_year AS year,count(*) AS movies FROM movie WHERE title_type='movie' AND start_year IS NOT NULL GROUP BY 1 ORDER BY 1 LIMIT :limit","SELECT start_year AS year,count(*) AS movies FROM movie WHERE title_type='movie' AND start_year IS NOT NULL GROUP BY 1 ORDER BY 1 LIMIT :limit")
query('compare_year_count',"comparison",[],"SELECT min(start_year) AS year,count(*) AS movies FROM movie WHERE title_type='movie' AND start_year=:year","SELECT min(start_year) AS year,count(*) AS movies FROM movie WHERE title_type='movie' AND start_year=:year")
query('compare_genres',"comparison",[],"SELECT genre,count(*) AS movies FROM movie LATERAL VIEW explode(split(genres,',')) e AS genre WHERE title_type='movie' GROUP BY genre ORDER BY movies DESC,genre LIMIT :limit","SELECT genre,count(*) AS movies FROM movie LATERAL VIEW explode(split(genres,',')) e AS genre WHERE title_type='movie' GROUP BY genre ORDER BY movies DESC,genre LIMIT :limit")
query('compare_genre_count',"comparison",[],"SELECT min(genre) AS genre,count(*) AS movies FROM movie LATERAL VIEW explode(split(genres,',')) e AS genre WHERE title_type='movie' AND genre=:genre","SELECT min(genre) AS genre,count(*) AS movies FROM movie LATERAL VIEW explode(split(genres,',')) e AS genre WHERE title_type='movie' AND genre=:genre")

query('rating_filters','review',[],
 """WITH ratings AS (SELECT movie_id,count(*) AS n,avg(score) AS average_score FROM fact_review GROUP BY movie_id)
 SELECT m.movie_id,m.primary_title AS title,m.start_year AS year,r.n AS logical_review_count,
 round(r.average_score,3) AS average_score FROM movie m JOIN ratings r ON r.movie_id=m.movie_id
 WHERE r.n>=:min_reviews AND r.average_score>=:min_score ORDER BY logical_review_count DESC,m.movie_id LIMIT :limit""",
 """SELECT movie_id,primary_title AS title,start_year AS year,n_reviews AS logical_review_count,
 round(mean_score,3) AS average_score FROM dim_movie WHERE n_reviews>0
 AND n_reviews>=:min_reviews AND mean_score>=:min_score ORDER BY logical_review_count DESC,movie_id LIMIT :limit""")


for _key in ('compare_genres','compare_genre_count'):
    for _mode in ('sql','warm_sql','optimized_sql'):
        QUERIES[_key][_mode]=QUERIES[_key][_mode].replace("WHERE title_type='movie'", "WHERE title_type='movie' AND genre RLIKE '^[A-Za-z].*'")

DEFAULTS = {"date_from":"1900-01-01","date_to":"2200-01-01","year": 2000, "weekday": "Tuesday", "title": "Harry Potter",
            "director": "Steven Spielberg", "actor": "Tom Hanks", "genre": "Action",
            "score": 3.0, "ratio": 0.5,
            "movie_id": "tt0241527", "actor2": "Tim Robbins",
            "year_from": 1990, "year_to": 2010, "limit": 50,
            "name": "Alfred Hitchcock", "min_reviews": 1, "min_score": 1.0}


@F.pandas_udf(returnType=DoubleType())
def _sentiment(text: pd.Series) -> pd.Series:
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
    analyzer = SentimentIntensityAnalyzer()
    return text.map(lambda t: analyzer.polarity_scores(t[:2000])["compound"])


def setup(spark, mode="baseline", warm=True):
    """Register the raw tables (always) and the optimized ones when mode == 'optimized'."""
    register_tables(spark)
    spark.udf.register("sentiment", _sentiment)
    if mode == "optimized":
        register_optimized(spark)
    if warm and os.environ.get('SPARK_WARM_CTES', '1') != '0':
        _warm(spark)


# rev 是 539 万条评论 JOIN + 含长文本的 DISTINCT，每条查询重算约 26 秒；其余 CTE 同理但更便宜。
# 这里每个 CTE 只算一次并缓存，查询改读 warm_<cte>（内存不足时自动溢写磁盘）。
WARM = ("mp", "rel", "mg", "rev", "cast_")
_WARM_APP = None


def _warm(spark):
    global _WARM_APP
    from pyspark import StorageLevel
    app_id = spark.sparkContext.applicationId
    if _WARM_APP == app_id:
        return
    _WARM_APP = app_id
    for cte in WARM:
        # cast_ 的定义依赖 mp，单独物化时要把 mp 一起带上
        defs = (CTE["mp"] + ",\n" + CTE[cte]) if cte == "cast_" else CTE[cte]
        df = spark.sql("WITH " + defs + f"\nSELECT * FROM {cte}").persist(StorageLevel.MEMORY_AND_DISK)
        df.count()
        df.createOrReplaceTempView(f"warm_{cte}")


def run(spark, query_name, mode="baseline", **params):
    """Run one query and return its rows and elapsed time in milliseconds.

    第一个形参叫 query_name 而不是 name：部分查询自身就有名为 name 的参数
    （如 person_avg_rating），否则 **params 会与形参冲突。
    """
    entry = QUERIES[query_name]
    sql = entry["optimized_sql"] if mode == "optimized" else None
    if not sql:
        sql = entry["warm_sql"] if _WARM_APP else entry["sql"]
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
