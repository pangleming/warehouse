# Spark warehouse: storage optimizations and before/after results

Results of `optimize.py` measured with `benchmark.py` on 2026-12-18. Raw numbers are in `evidence/`.
All 17 application queries return identical results before and after (same `result_hash`).

## 1. Summary

| Metric | Baseline | Optimized |
|---|---:|---:|
| Sum of the 17 application queries (median ms) | 9,728 | 1,028 (9.5x less) |
| Median per-query speedup | | 5.5x |
| Geometric mean speedup | | 5.9x |
| Best / worst query | | 80.7x (`movies_positive_reviews`) / 0.74x (`genre_distribution`) |
| Storage | raw tables 70.3 MB | optimized tables 80.3 MB (1.14x the raw size; 150.6 MB if both are kept) |
| Build time of the optimized tables | | 17.5 s |

Read these figures with Section 6 in mind: the review data used is a small fraction of the full dataset.

## 2. Test setup

| Item | Value |
|---|---|
| Machine | macOS arm64, 12 CPU cores, Spark 4.0.5 `local[*]`, driver memory 8 GB, Java 21, Python 3.9.6 |
| Source code state | working tree on top of commit `9ee52df` |
| Data | `data/full/warehouse/`: 45,517 movies, 173,120 products, 90,092 product-movie links, 280,594 people, 781,252 credits, **22,152 reviews** |
| Method | one warm-up query; each query run 3 times; median reported; time = planning + execution + collecting rows to the driver; caches cleared between runs |
| Parameters | defaults of `queries.DEFAULTS` (year 2000, genre Action, director Steven Spielberg, actor Tom Hanks, score 3.0, ratio 0.5, title "Harry Potter") |
| Correctness check | SHA-1 of the sorted result rows must match between baseline and optimized |

## 3. The optimizations

| # | Optimization | What the baseline pays for on every query |
|---|---|---|
| 1 | **Slim fact table** (`fact_review`): reviews de-duplicated per movie, sentiment computed once, text dropped, 5 columns left | Join of `review` with `product_movie`, `DISTINCT` over the full review text, and the Python VADER function over every review |
| 2 | **Denormalized movie dimension** (`dim_movie`): versions, parsed release date (year/quarter/month/weekday), genre array, lower-case title, review count, mean score and positive count in one row | Parsing the release-date string with up to 4 formats after joining `product_movie` and `product`; joins with reviews to get averages; exploding the genre string |
| 3 | **Pre-aggregated collaborations** (`agg_actor_pair`, `agg_director_actor`, `agg_genre_actor_pair/trio`, `agg_person_movies`, `agg_person_participation`) | Self-joins of the cast table (2-way and 3-way) over 416 thousand credits, plus the review counts per movie |
| 4 | **Partitioning only where queries filter**: `genre` and `kind` | Reading the whole table to find one genre or one role |
| 5 | **File layout**: Parquet + Snappy, 1 to 8 files per table, rows sorted by the filter column (`start_year`, `name_lower`, `movie_id`) | Many small files, and no row-group skipping |

Which optimizations each query uses (design mapping, **not** an isolated measurement; no ablation was run):

| Query | Speedup | Uses |
|---|---:|---|
| `movies_by_year` | 1.21x | 2, 5 |
| `releases_by_month` / `quarter` / `weekday` | 5.66x / 3.88x / 5.52x | 2 |
| `versions_by_title` | 2.80x | 2 |
| `movies_by_director` / `movies_by_actor` | 3.51x / 3.14x | 3, 4, 5 |
| `movies_participated` | 4.67x | 3, 5 |
| `top_actor_pairs` | 5.61x | 3 |
| `top_director_actor` | 9.21x | 3 |
| `genre_top_pair` / `genre_top_trio` | 43.26x / 38.48x | 1, 3, 4 |
| `movies_by_genre` / `genre_distribution` | 1.14x / 0.74x | 4 |
| `movies_rated_above` | 11.59x | 1, 2 |
| `movies_positive_reviews` | 80.68x | 1, 2 |
| `genre_year_score` | 8.56x | 1, 2 |

## 4. Results

| Query | Category | Before (ms) | After (ms) | Speedup |
|---|---|---:|---:|---:|
| movies_by_year | time | 46 | 38 | 1.21 |
| releases_by_month | time | 464 | 82 | 5.66 |
| releases_by_quarter | time | 270 | 69 | 3.88 |
| releases_by_weekday | time | 243 | 44 | 5.52 |
| versions_by_title | title | 188 | 67 | 2.80 |
| movies_by_director | director | 166 | 47 | 3.51 |
| movies_by_actor | actor | 176 | 56 | 3.14 |
| movies_participated | actor | 200 | 43 | 4.67 |
| top_actor_pairs | collaboration | 1,149 | 205 | 5.61 |
| top_director_actor | collaboration | 806 | 88 | 9.21 |
| genre_top_pair | collaboration | 1,285 | 30 | 43.26 |
| genre_top_trio | collaboration | 1,258 | 33 | 38.48 |
| movies_by_genre | genre | 36 | 32 | 1.14 |
| genre_distribution | genre | 66 | 89 | 0.74 |
| movies_rated_above | reviews | 363 | 31 | 11.59 |
| movies_positive_reviews | reviews | 2,662 | 33 | 80.68 |
| genre_year_score | combined | 350 | 41 | 8.56 |

By category (sum of medians): collaboration 4,499 to 355 ms; reviews 3,025 to 64 ms; time 1,022 to 233 ms; actor 376 to 99 ms;
combined 350 to 41 ms; title 188 to 67 ms; director 166 to 47 ms; genre 102 to 121 ms.

### How much of this is noise?

The 11 lineage queries that ran are **not** optimized: they read the same raw tables in both runs. Their before/after ratios
range from **0.86x to 1.26x**. So differences inside roughly 0.8x to 1.3x cannot be told apart from measurement noise
with 3 runs. By that yardstick:

- `movies_by_year` (1.21x) and `movies_by_genre` (1.14x) show **no measurable gain**.
- `genre_distribution` (0.74x, +23 ms) is just outside the noise band; it is probably a real, small slowdown.
- Every other application query is well outside the noise band.

### The floor of about 30 ms

Five optimized queries finish in 30 to 33 ms and three baseline queries already sit at 36 to 66 ms. That is close to the fixed cost
of planning and launching a Spark job in local mode, so no optimization can make them much faster. Speedups above 10x come from
queries whose baseline did real work (joins, the sentiment function), not from the optimized side getting faster than this floor.

## 5. Storage cost

| Table | Rows | Size (MB) | Share |
|---|---:|---:|---:|
| agg_actor_pair | 1,527,331 | 46.87 | 58.4% |
| agg_director_actor | 373,700 | 8.04 | 10.0% |
| bridge_movie_person | 416,293 | 7.39 | 9.2% |
| agg_person_participation | 280,594 | 6.88 | 8.6% |
| agg_person_movies | 175,712 | 5.51 | 6.9% |
| dim_movie | 45,517 | 1.99 | 2.5% |
| agg_genre_actor_trio | 69,071 | 1.59 | 2.0% |
| agg_genre_actor_pair | 26,088 | 0.94 | 1.2% |
| bridge_movie_genre | 95,709 | 0.70 | 0.9% |
| fact_review | 12,230 | 0.35 | 0.4% |
| **Total** | | **80.26** | |

The raw tables take 70.3 MB, so keeping both takes about 150.6 MB. One table, `agg_actor_pair`, is 58% of the cost,
because it stores every pair, even pairs that appeared in a single movie.

## 6. Limits of these results

1. **Reviews are partial.** The Parquet was built with `review_max_lines: 200000` (see `parquet_build_params` in the benchmark JSON),
   so there are 22,152 reviews, of which 12,230 are unique per movie. SNAP's Movies & TV file has about 7.9 million. Movie,
   person and credit tables are complete, so the people, time, title and collaboration results use full-size dimensions.
   The review-dependent queries (`movies_rated_above`, `movies_positive_reviews`, `genre_top_*`, `genre_year_score`)
   were measured on a small share of the reviews. Their baseline cost grows with the number of reviews and the optimized
   cost mostly does not, so the gap will probably widen, but that is an expectation, not a measurement.
2. **Only 3 runs per query**, and the first one is slower (for example 3,448 ms against 2,662 ms for `movies_positive_reviews`).
   Use at least 5 runs for the final report.
3. **No ablation.** The mapping in Section 3 says which optimizations a query uses, not how much each contributes.
4. **Single machine, local mode.** Nothing here measures distribution across nodes. `spark.sql.shuffle.partitions` is 64 for 12 cores;
   lowering it was not tried and might help the baseline.
5. **One parameter set.** Equality of results was checked with the default parameters only. Other values can be tested with
   `--param key=value` on both runs.
6. **Snapshot tables.** The optimized tables do not update themselves when the warehouse changes.
7. **Sentiment quality.** VADER is a general English lexicon and has not been validated against human labels on movie reviews.
   "Positive review" counts are only as good as that score.
8. **Counting rule.** `fact_review` collapses copies of the same review across editions of a movie. The Neo4j loader counts
   reviews by `Review` node. Totals can therefore differ between engines (see `VERIFY.md`, open items).

## 7. What Spark is suited for in this project

- **Good fit:** scans and aggregations over many rows (counts by year, genre or rating, review statistics), text processing over all
  reviews (sentiment), batch precomputation of collaborations, and any new report that needs a full pass over the data.
- **Poor fit:** single-entity lookups where the answer is a few rows. Even the best case took about 30 ms because of job start-up.
  A relational index or a graph index can answer such lookups without that fixed cost; this has not been measured on the same
  queries across engines yet.
- **Multi-hop relationships** (chains of collaborators) are natural in a graph and awkward in tables. Fixed-size combinations
  (pairs and trios) were solved here by precomputing them.

## 8. Suggested next experiments

1. Rebuild the Parquet with all reviews (`build_warehouse.py --review-max-lines 0`; or take the full output of the Spark review ETL), then rerun the
   whole flow with `--runs 5`. This is the most important step.
2. `genre_distribution` and `movies_by_genre`: check how many files the genre partitioning created
   (`find data/full/optimized/bridge_movie_genre -name "*.parquet" | wc -l`). If the answer is in the hundreds for a 0.7 MB table,
   the slowdown likely comes from reading many tiny files; try `files=1` and no partition for that table.
3. `top_actor_pairs` only reached 5.6x because it must scan and sort all 1.5 million pairs to find the top 20. Storing only pairs
   with `n_movies >= 2` would shrink the biggest table, but it changes the result when fewer than 20 such pairs exist,
   so compare hashes after trying it.
4. Run the three engines on the same snapshot, parameters, ordering and limits before drawing cross-engine conclusions.
5. Ablation: disable one optimization at a time to attribute the gains.

## 9. Reproduce

```bash
python3 python/spark/benchmark.py --mode baseline
python3 python/spark/optimize.py
python3 python/spark/benchmark.py --mode optimized
python3 python/spark/benchmark.py --compare benchmark_results/benchmark_baseline_latest.json benchmark_results/benchmark_optimized_latest.json
```