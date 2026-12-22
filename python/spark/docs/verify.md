# Spark warehouse acceptance record · 2026-12-22

Run on repository commit `62a11b3`, input `data/full/warehouse/` (13 Parquet tables from the team pipeline) and `data/full/out/classification.csv`.
Machine: macOS arm64, 12 cores, Spark 4.0.5 `local[*]`, 8 GB driver, Java 21, Python 3.9.6.
Commands, from the repository root (raw output in `evidence/`):

```bash
python3 python/spark/benchmark.py --mode baseline          # evidence/benchmark_baseline.json
python3 python/spark/optimize.py                           # evidence/optimize_build.json
python3 python/spark/benchmark.py --mode optimized         # evidence/benchmark_optimized.json
python3 python/spark/benchmark.py --compare python/spark/benchmark_results/benchmark_baseline_latest.json python/spark/benchmark_results/benchmark_optimized_latest.json   # evidence/compare.txt
python3 python/spark/lineage.py all --out python/spark/evidence/lineage_results.json     # evidence/lineage_results.json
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

The tables agree with each other: the 173,120 pages in `product` equal the pages classified as movie, non-movie or review in `classification.csv`
(126,979 + 38,089 + 8,052), and the 126,979 movie pages equal the rows of `merge_decision` (90,092 accepted + 25,010 rejected + 11,877 ambiguous).
The 19,333 reviews that have a page split exactly into 16,239 + 2,250 + 844 by page classification.

## Correctness of the optimized tables

- 17 of 17 application queries return the same rows from the raw tables and from the optimized tables (same `result_hash`, default parameters).
- All 14 lineage queries ran, none skipped. They return the same hash in both modes, as expected: they always read the raw tables.
- Optimized tables built in 17.8 s: 10 tables, 80.26 MB against 70.3 MB of raw data.

## Performance

Sum of the 17 application queries: 10,284 ms before, 1,000 ms after (10.3x). Median speedup per query 5.4x, geometric mean 6.2x, range 0.77x to 89.3x.
The ratios of the 14 unchanged lineage queries span 0.83x to 1.30x, which is the noise level of a 3-run median; `movies_by_year` (1.10x)
and `movies_by_genre` (1.20x) fall inside it. `genre_distribution` (0.77x) is slower after optimization. Full table and discussion in [OPTIMIZATION.md](OPTIMIZATION.md).

## Lineage queries

All 14 ran without errors and their answers are in `evidence/lineage_results.json`. Summary (details and caveats in [LINEAGE.md](LINEAGE.md)):

- **Non-movie data:** 38,089 of 173,120 pages (22.0%) were classified as non-movie and 8,052 (4.7%) as needing review. 2,250 reviews (10.2%) belong to non-movie pages and 844 (3.8%) to pages needing review.
- **Harry Potter:** 8 films, 47 pages merged into them, 4 pages for the first film (VHS, DVD, UMD, Blu-ray). 38 more pages mentioning the series were not merged.
- **Review funnel:** 22,152 reviews read, 19,333 with a page, 12,822 on pages matched to a movie, 12,230 unique per movie.

## Open items

1. **Full reviews.** Rebuild with all reviews and repeat the flow. Review-dependent speedups were measured on about 0.3% of the reviews
   (22,152 of roughly 7.9 million), and the Harry Potter films have no reviews in this snapshot.
2. **Agree one review counting rule across engines.** The funnel confirms that the Neo4j figure of 12,822 reviews on movies equals step 4
   (reviews of pages matched to a movie), while Spark keeps 12,230 after collapsing copies of one review across editions of a movie.
   The 592 difference is exactly that rule. Choose one definition for the three engines.
3. **Recall of the page matching.** 9,462 of the 11,877 ambiguous pages (80%) carry the reason `title_exact`, and 5 pages of the first
   Harry Potter film are among them. The number of versions per movie is therefore probably a lower bound. See LINEAGE.md.
4. **Pages without any merge decision.** 8 of the 38 unmerged Harry Potter pages have no decision at all, including two VHS pages of the first film.
   Check their classification in `classification.csv`.
5. **`genre_distribution` is slower after optimization.** Proposed check in OPTIMIZATION.md, Section 8.
6. **No automated tests of the tables yet** (primary keys, references, value ranges, baseline equals optimized). Required by the project deliverables.
7. **Windows** was not run. Reading and benchmarking need no extra setup; writing tables needs `winutils`.
8. **Cross-engine comparison** still needs the same snapshot, parameters, ordering, limits and timing boundary on the relational, Spark and graph sides.