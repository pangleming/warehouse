# Spark warehouse: storage model

Distributed file-based warehouse built with Spark (SparkSQL) on top of the 13 Parquet tables in `data/full/warehouse/`.
Tables are plain Parquet + Snappy folders under `python/spark/optimized/` (no Hive metastore), registered as temporary
views at start-up, so the same code runs on macOS, Linux and Windows.

## Data flow

```mermaid
flowchart LR
  review & product_movie --> fact_review
  fact_review & movie & product & product_movie --> dim_movie
  movie_person & person --> bridge_movie_person
  movie & dim_movie --> bridge_movie_genre
  bridge_movie_person --> agg_person_movies
  person & movie_person --> agg_person_participation
  bridge_movie_person --> agg_actor_pair & agg_director_actor
  bridge_movie_person & bridge_movie_genre --> agg_genre_actor_pair & agg_genre_actor_trio
```

Layers: **raw** (the 13 input tables, never modified) → **fact** (`fact_review`) → **dimension** (`dim_movie`) →
**bridges** (many-to-many relations) → **aggregates** (pre-computed collaborations).
Every optimized table is derived with the same CTEs as the baseline queries (`queries.CTE`), so both versions share one
definition of review, release date, cast and genre.

## Input tables read

`movie`, `product`, `product_movie`, `person`, `movie_person`, `review` feed the application queries.
`merge_decision`, `source_record`, `review_mapping`, `field_assertion`, `field_selection` feed only the lineage queries.
`person_alias` and `reviewer` are not used. Column types are declared in `common.SCHEMAS`: pandas wrote integers with
nulls as `double` and missing text as `""`, so the loader casts each column and turns `""` into `NULL`.

## Definitions (must match the other storage engines)

| Term | Definition |
|---|---|
| Movie year | IMDb `start_year` |
| Month, quarter, weekday | Earliest release date among the movie's Amazon products. This is a product (DVD/VHS) date, not the theatre premiere. Formats `MMMM d, yyyy`, `MMM d, yyyy`, `d MMMM yyyy`, `yyyy-MM-dd`; anything else becomes `NULL` and the movie is left out of date queries |
| Version | Distinct Amazon product (ASIN) linked to the movie in `product_movie` |
| Review | One row per movie, reviewer, time, score, summary and text. The same review repeated on several editions of one movie counts once |
| Positive review | VADER compound score >= 0.05 on `summary + ". " + text` (first 2000 characters) |
| Positive movie | Share of positive reviews >= `ratio` (default 0.5) |
| Actor | Role `actor` or `actress`. Everything else (writer, producer...) is ignored in cast queries |
| Participated | Any role in `movie_person` |
| Director | Role `director`; duplicated rows in the source are collapsed |
| Pair/trio ranking by genre | Sum of unique reviews of the movies where the whole group appears in that genre. Movies with no reviews do not count |

## Optimized tables

Row counts and sizes are from the build in `evidence/optimize_build.json` (partial review data, see `VERIFY.md`).
Column types come from the Parquet files; partition columns are stored as folder names and appear last.

### `fact_review`: one row per movie and unique review
12,230 rows, 0.35 MB, 8 files, sorted by `movie_id`.

| Column | Type | Note |
|---|---|---|
| movie_id | string | |
| reviewer_id | string | |
| review_time | bigint | Unix seconds |
| score | double | 1-5 |
| sentiment | double | VADER compound, -1 to 1 |

Review text is deliberately not stored: it is the heaviest column and no application query needs it after the sentiment is computed.

### `dim_movie`: one row per movie
45,517 rows, 1.99 MB, 1 file, sorted by `start_year`.

| Column | Type | Note |
|---|---|---|
| movie_id | string | key |
| primary_title, title_lower | string | lower-case copy for case-insensitive search |
| start_year | int | |
| genres | string | original comma-separated list |
| genre_list | array<string> | |
| n_versions | bigint | distinct ASINs |
| release_date | date | earliest product date |
| release_year, release_month, release_quarter | int | |
| release_weekday | string | English day name |
| n_reviews | bigint | 0 when none |
| mean_score | double | NULL when no reviews |
| n_positive | bigint | |

### `bridge_movie_person`: movie, person and role group
416,293 rows, 7.39 MB, partitioned by `kind`, sorted by `movie_id`.
Columns: `movie_id` string, `person_id` string, `name` string, `kind` string (`director` or `actor`, partition).

### `bridge_movie_genre`: one row per movie and genre
95,709 rows, 0.70 MB, partitioned by `genre`.
Columns: `movie_id` string, `n_reviews` bigint, `genre` string (partition).

### `agg_person_movies`: movies per person and role group
175,712 rows, 5.51 MB, partitioned by `kind`, sorted by `name_lower`.
Columns: `person_id`, `name`, `name_lower` (string), `movies` bigint, `kind` (partition).

### `agg_person_participation`: movies per person in any role
280,594 rows, 6.88 MB, sorted by `name_lower`. Columns: `person_id`, `name`, `name_lower`, `movies` bigint.

### `agg_actor_pair`: co-starring pairs
1,527,331 rows, 46.87 MB. Columns: `p1`, `name_1`, `p2`, `name_2` (string, `p1 < p2`), `n_movies` bigint.
Every pair is stored, including pairs that appear in one movie, so results match the baseline exactly.

### `agg_director_actor`: director and actor pairs
373,700 rows, 8.04 MB. Columns: `director_id`, `director_name`, `actor_id`, `actor_name` (string), `n_movies` bigint.

### `agg_genre_actor_pair` and `agg_genre_actor_trio`: groups per genre, ranked by reviews
26,088 and 69,071 rows, 0.94 and 1.59 MB, partitioned by `genre`.
Columns: `p1`, `name_1`, `p2`, `name_2` [, `p3`, `name_3`] (string, ids strictly increasing), `reviews` bigint, `genre` (partition).
Only movies with at least one review contribute.

## Layout decisions

| Decision | Applied to | Reason |
|---|---|---|
| Partition by `genre` | genre bridges and aggregates | queries always filter on one genre; Spark reads one folder |
| Partition by `kind` | person bridge and aggregate | queries always filter on director or actor |
| No partition | everything else | no query filters on a low-cardinality column; extra folders only add file-listing cost |
| Sort inside files | `dim_movie` by year, person tables by lower-case name, `fact_review` by movie | Parquet min/max statistics let Spark skip row groups |
| Files per table (1 to 8) | all | avoids hundreds of tiny files; 8 for the larger tables so work can run in parallel |
| Parquet + Snappy | all | columnar, splittable, fast to decompress |

Not used: bucketing (needs a metastore, which would break the Windows setup) and Z-ordering/Delta (extra dependency).

## Rebuild semantics

`python3 python/spark/optimize.py` overwrites every table. The tables are a snapshot of `data/full/warehouse/`:
rebuild after any change to the source Parquet, otherwise queries answer from stale data.
