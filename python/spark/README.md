# Spark / SparkSQL warehouse

Input: the 13 Parquet tables produced by the team pipeline in `data/full/warehouse/`. The code reads them with SparkSQL,
runs the application and lineage queries, builds an optimized set of Parquet tables and records execution times in JSON.
Everything runs on macOS, Linux and Windows without a Hive metastore.

## Storage model

```mermaid
flowchart LR
  raw[13 raw Parquet tables] --> fact_review --> dim_movie
  raw --> bridge_movie_person --> agg[agg_* pre-computed collaborations]
  dim_movie --> bridge_movie_genre --> agg
```

The raw tables are never modified. The optimized layer has one fact table (`fact_review`), one denormalized dimension
(`dim_movie`), two bridge tables and six aggregate tables. Genre and role (`director`/`actor`) are the only partition columns.
Column types, sizes, partitioning and counting rules are in [DATA_MODEL.md](DATA_MODEL.md).

## Run

From the repository root. Java 17 or 21 is required.

macOS / Linux:

```bash
python3 -m pip install -r python/spark/requirements.txt
python3 python/spark/common.py                 # row count of every table and the parameters the Parquet was built with
python3 python/spark/queries.py --list
python3 python/spark/queries.py all
python3 python/spark/lineage.py all --out python/spark/evidence/lineage_results.json   # also saves the answers
```

Windows (PowerShell): same commands with `python` instead of `python3`. Reading and benchmarking need nothing else.
Writing the optimized tables (`optimize.py`) needs `winutils.exe` and `hadoop.dll` and the variable `HADOOP_HOME`;
the script explains this if they are missing.

Benchmark and optimization flow:

```bash
python3 python/spark/benchmark.py --mode baseline
python3 python/spark/optimize.py
python3 python/spark/benchmark.py --mode optimized
python3 python/spark/benchmark.py --compare python/spark/benchmark_results/benchmark_baseline_latest.json python/spark/benchmark_results/benchmark_optimized_latest.json
```

Useful options: `--runs 5`, `--only name1,name2`, `--skip name`, `--category collaboration`, `--no-lineage`,
`--param genre=Drama --param year=1995`. A JSON file is rewritten after every query, so an interrupted run keeps its partial results.
Set `SPARK_DRIVER_MEMORY=12g` if Spark runs out of memory.

Everything the scripts produce stays inside this folder: `optimized/` (the Parquet tables) and `benchmark_results/` (timings and build reports).
Both are regenerable, so add `python/spark/optimized/` and `python/spark/benchmark_results/` to `.gitignore`. The runs that back the
documents are copied to `evidence/` and are committed.

`optimize.py` overwrites the optimized tables each time. Rerun it whenever `data/full/warehouse/` changes; the tables are a snapshot.

## Python interface for the application layer

```python
from common import get_spark
import queries, lineage

spark = get_spark()
queries.setup(spark, "optimized")     # "baseline" reads only the raw tables
lineage.setup(spark)
result = queries.run(spark, "genre_top_pair", mode="optimized", genre="Drama")
# {"rows": [{...}, ...], "ms": 31.2}   ms = planning + execution + collecting rows
```

`queries.QUERIES` and `lineage.LINEAGE` list every query with its category. Parameters are passed as Spark SQL named
markers (`:genre`), never concatenated into the text. `lineage.run` returns `{"skipped": reason}` when an input file is missing.
This is a Python API, not HTTP; wrapping it behind the same routes as the Neo4j adapter would be a small addition.

## Application queries

| Query | Parameters | Meaning | Optimized table |
|---|---|---|---|
| movies_by_year | year | movies with that IMDb year | dim_movie |
| releases_by_month | year | movies per month and quarter of Amazon release | dim_movie |
| releases_by_quarter | year | movies per quarter | dim_movie |
| releases_by_weekday | weekday | movies whose first Amazon release was on that weekday | dim_movie |
| versions_by_title | title | movies whose title contains the text, with their number of versions | dim_movie |
| movies_by_director | director | movies directed by that name (one row per person id) | agg_person_movies |
| movies_by_actor | actor | movies starred in (actor/actress credits) | agg_person_movies |
| movies_participated | actor | movies with any credit | agg_person_participation |
| top_actor_pairs | none | 20 pairs with most movies together | agg_actor_pair |
| top_director_actor | none | 20 director and actor pairs with most movies | agg_director_actor |
| genre_top_pair | genre | 10 actor pairs with most reviews in a genre | agg_genre_actor_pair |
| genre_top_trio | genre | 10 actor trios with most reviews in a genre | agg_genre_actor_trio |
| movies_by_genre | genre | number of movies in the genre | bridge_movie_genre |
| genre_distribution | none | movies per genre | bridge_movie_genre |
| movies_rated_above | score | movies with mean score above the value | dim_movie |
| movies_positive_reviews | ratio | movies whose share of positive reviews reaches the value | dim_movie |
| genre_year_score | genre, year, score | movies of a genre from a year on with mean score above the value, best first | dim_movie |

Defaults for every parameter are in `queries.DEFAULTS`. Name matching is case-insensitive and exact; two people with the same name
appear as separate rows.

## Lineage queries

| Query | Question |
|---|---|
| review_funnel | records left after each ETL step: raw review blocks, logical reviews, reviews with a product page, reviews of matched movies, unique reviews per movie, pages, matched pages |
| non_movie_asins | reviews whose ASIN has no page in the warehouse (non-movie or not crawled) |
| page_decisions, rejection_reasons | accepted, ambiguous and rejected pages, and why |
| non_movie_classified, non_movie_reasons, reviews_by_origin | exact non-movie counts, reasons, and reviews split by page decision; read `data/full/out/classification.csv` (or `CLASSIFICATION_CSV`) and are skipped if it is missing |
| franchise_summary | movies, versions and pages with a snapshot for a title prefix (default Harry Potter) |
| franchise_movies | per movie: versions, pages, reviews on pages and unique reviews |
| franchise_first_movie_pages | the pages merged into the first movie, with match rule and source file |
| franchise_unmerged_pages | franchise pages that did not become a movie, and why |
| field_provenance | candidate values and chosen value of every field of the first movie |
| selection_rules, field_conflicts | which rule chose each final value; how often the IMDb and Amazon candidate strings differ (plain text comparison: a signal, not an error rate, because formats and vocabularies differ) |

A franchise movie is a `movie` whose title starts with `<franchise> and the`. Lineage queries always read the raw tables.
The benchmark JSON keeps only timings and row counts; use `--out` to keep the answers themselves for the report.

## Limits and counting rules

- Month, quarter and weekday come from Amazon product release dates, not theatre premieres. IMDb gives only the year.
- A review repeated on several editions of one movie counts once, so totals can differ from the Neo4j graph, which counts `Review` nodes.
  A bundle review counts for each movie linked to its page; do not add per-movie totals across movies.
- `pages_with_snapshot` counts only pages with an HTML snapshot. The Parquet was built with `source_html_limit: 500`.
- The review data is partial when `review_max_lines` is 200000; check the first line printed by `common.py`.
- Without `classification.csv` the non-movie count is only a proxy (`non_movie_asins`), and rejected matches cannot be used to infer it.
- Sentiment is a VADER score and has not been validated on this corpus.

## Results and further reading

- [OPTIMIZATION.md](OPTIMIZATION.md): optimizations, before and after times, storage cost, limits.
- [DATA_MODEL.md](DATA_MODEL.md): table dictionary and definitions.
- [VERIFY.md](VERIFY.md): acceptance record and open items.
- [LINEAGE.md](LINEAGE.md): answers to the lineage questions on this snapshot and how to read them.
- `evidence/`: benchmark JSON files, build report, compare output and the lineage answers (`lineage_results.json`).

## Files

| File | Role |
|---|---|
| common.py | Spark session, paths, table loading and casting, optimized-table loading |
| queries.py | the 17 application queries in baseline and optimized form |
| lineage.py | the 14 lineage queries |
| optimize.py | builds the optimized tables |
| benchmark.py | runs all queries, writes JSON, compares two runs |