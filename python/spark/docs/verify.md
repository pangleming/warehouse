# Spark warehouse acceptance record · 2026-12-18

Run on the working tree on top of repository commit `9ee52df`, input `data/full/warehouse/` (13 Parquet tables from the team pipeline).
Machine: macOS arm64, 12 cores, Spark 4.0.5 `local[*]`, 8 GB driver, Java 21, Python 3.9.6.
Commands, from the repository root (raw output in `evidence/`):

```bash
python3 python/spark/benchmark.py --mode baseline          # evidence/benchmark_baseline.json
python3 python/spark/optimize.py                           # evidence/optimize_build.json
python3 python/spark/benchmark.py --mode optimized         # evidence/benchmark_optimized.json
python3 python/spark/benchmark.py --compare benchmark_results/benchmark_baseline_latest.json benchmark_results/benchmark_optimized_latest.json   # evidence/compare.txt
```

## Input check

Row counts read by Spark match the counts the Neo4j loader reports for the same snapshot (`python/graph_c/evidence/audit.json`, branch `feature/neo4j-graph-c`):

| Table | Rows | Table | Rows |
|---|---:|---|---:|
| movie | 45,517 | merge_decision | 126,979 |
| product | 173,120 | source_record | 22,657 |
| product_movie | 90,092 | field_assertion | 320,336 |
| person | 280,594 | field_selection | 181,476 |
| movie_person | 781,252 | review_mapping | 22,152 |
| review | 22,152 | | |

The Parquet was built with `review_max_lines: 200000` and `source_html_limit: 500`. Reviews and page snapshots are therefore partial;
every review-based figure describes this snapshot only.

## Correctness of the optimized tables

- 17 of 17 application queries return the same rows from the raw tables and from the optimized tables (same `result_hash`, default parameters).
- The 11 lineage queries that ran return the same hash in both runs, as expected: they always read the raw tables.
- 3 lineage queries were skipped because `data/full/out/classification.csv` is not available: `non_movie_classified`, `non_movie_reasons`, `reviews_by_origin`.
- Optimized tables built in 17.5 s: 10 tables, 80.26 MB against 70.3 MB of raw data.

## Performance

Sum of the 17 application queries: 9,728 ms before, 1,028 ms after. Median speedup per query 5.5x. Range 0.74x to 80.7x.
Ratios of the 11 unchanged lineage queries span 0.86x to 1.26x, which is the noise level of a 3-run median; `movies_by_year` (1.21x)
and `movies_by_genre` (1.14x) fall inside it. Full table and discussion in [OPTIMIZATION.md](OPTIMIZATION.md).

## Lineage queries on this snapshot

All ran without errors. Number of rows returned: `review_funnel` 7, `page_decisions` 3, `rejection_reasons` 20, `franchise_summary` 1,
`franchise_movies` 8 (one per film), `franchise_first_movie_pages` 4 (pages merged into the first film), `franchise_unmerged_pages` 38,
`field_provenance` 7, `selection_rules` 6, `field_conflicts` 4. `versions_by_title` with "Harry Potter" returned 11 movies.
The values themselves (number of versions, pages, non-movie pages) are printed by `python3 python/spark/lineage.py all` and should be copied
into the project report from a final run on the full data.

## Open items

1. **Full reviews.** Rebuild with all reviews and repeat the three steps. Review-dependent speedups were measured on about 0.3% of the reviews
   (22,152 of roughly 7.9 million).
2. **Review counting rule differs from the graph.** Spark keeps 12,230 unique reviews per movie after collapsing copies of one review across
   editions of the same movie. The Neo4j audit reports 12,822 distinct reviews reaching 283 movies. The 592 difference is consistent with
   that rule but has not been checked. `review_funnel` steps 4 and 5 should show the same two figures; confirm it, then agree one rule so the
   three engines count the same way.
3. **`classification.csv`** is missing: the exact non-movie count cannot be produced yet.
4. **`genre_distribution` is 0.74x** (slower after optimization). Likely cause and proposed check are in OPTIMIZATION.md, Section 8.
5. **No automated tests of the tables yet** (primary keys, references, value ranges, baseline equals optimized). Required by the project deliverables.
6. **Windows** was not run. Reading and benchmarking need no extra setup; writing tables needs `winutils`.
7. **Cross-engine comparison** still needs the same snapshot, parameters, ordering, limits and timing boundary on the relational, Spark and graph sides.