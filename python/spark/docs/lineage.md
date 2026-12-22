# Data lineage: answers and use cases

Answers produced by `lineage.py` on the 2026-12-22 snapshot (`evidence/lineage_results.json`). The review data is partial
(`review_max_lines: 200000`) and only 500 page snapshots were processed (`source_html_limit: 500`), so review and snapshot figures describe this snapshot only.

## 1. How much non-movie data did we identify?

Source: `classification.csv` (`non_movie_classified`, `non_movie_reasons`, `reviews_by_origin`).

| Page classification | Pages | Share of pages | Reviews on those pages | Share of reviews |
|---|---:|---:|---:|---:|
| movie | 126,979 | 73.3% | 16,239 | 73.3% |
| non_movie | 38,089 | 22.0% | 2,250 | 10.2% |
| review (needs manual check) | 8,052 | 4.7% | 844 | 3.8% |
| no page in the crawl | | | 2,819 | 12.7% |
| **Total** | **173,120** | | **22,152** | |

Reasons for the non-movie decision (a page can carry several flags, so the rows add up to more than 38,089):
non-movie category 14,701; series title 9,644; multi-film collection 7,172; soft non-movie category 4,678; fitness keyword 4,579;
non-movie genre 4,022; very long runtime 3,727; concert keyword 2,731; non-movie title 2,297; long collection runtime 1,229; sports event 1,076;
brand byline 864; no data 855; TV genre 200; collection title 147; non-movie media 106; weak non-movie genre 36.

The 2,819 reviews of "no page in the crawl" belong to 79 ASINs (`non_movie_asins`) that are not in `product` and not in `classification.csv`.
They were never classified, so they cannot be called non-movie.

Pages classified as movie are not all movies in the warehouse: 90,092 were matched to an IMDb movie, 25,010 were rejected and 11,877 left ambiguous.
Rejected matches say nothing about being non-movie. The main reasons: no IMDb candidate 16,441; no evidence 5,912; low score 2,657;
ambiguous with an exact title 9,462.

## 2. Harry Potter series

Source: `franchise_summary`, `franchise_movies`, `franchise_first_movie_pages`, `franchise_unmerged_pages`.
A film is a `movie` whose title starts with "Harry Potter and the".

| Film | Year | Pages merged (versions) |
|---|---:|---:|
| Sorcerer's Stone | 2001 | 4 |
| Chamber of Secrets | 2002 | 10 |
| Prisoner of Azkaban | 2004 | 7 |
| Goblet of Fire | 2005 | 6 |
| Order of the Phoenix | 2007 | 4 |
| Half-Blood Prince | 2009 | 9 |
| Deathly Hallows: Part 1 | 2010 | 3 |
| Deathly Hallows: Part 2 | 2011 | 4 |
| **Total** | | **47** |

- **Films found:** 8. **Versions (Amazon pages) merged:** 47, one version per distinct ASIN.
- **First film, pages consolidated:** 4 pages, all with confidence `high`: B00003CXI0 (VHS), B000639Z48 (DVD), B000E1MXVE (UMD), B004WQ1Z0C (Blu-ray).
  Each comes with its matching evidence, for example exact title plus description match, or title plus director, actors and runtime.
- **Web snapshots:** none of these pages has an HTML snapshot (`pages_with_snapshot` is 0) because only 500 pages were processed, so the source file and hash are empty.
- **Reviews:** none of these pages has reviews in this snapshot (partial review file), so the per-film review counts are 0.

Not merged: 38 more pages mention the series. 13 are ambiguous with reason `title_exact`, 2 more ambiguous with an exact title plus other evidence,
4 ambiguous without a title match (multi-film sets such as "Years 1-5"), 11 were rejected for lack of candidates, and 8 have **no merge decision** at all.
Nine of them are about the first film, among them five ambiguous pages whose title matched exactly (reason `title_exact`) and two VHS pages with no decision.
These look like further versions of the film, so the number of versions per film is probably a lower bound; this was not verified page by page.

## 3. Review funnel

| Step | Records |
|---|---:|
| Raw review blocks read | 22,152 |
| Logical reviews after merging duplicate blocks | 22,152 |
| Reviews of ASINs with a page in the warehouse | 19,333 |
| Reviews of pages matched to a movie | 12,822 |
| Unique reviews per movie (copies across editions counted once) | 12,230 |

A further 3,417 reviews sit on pages classified as movie that were not matched to an IMDb movie (16,239 − 12,822).

## 4. Where field values come from

Every final value of a movie has candidates with their source and extraction rule (`field_provenance`, `selection_rules`).
For the first Harry Potter film: title, genres and runtime each have an IMDb candidate and an Amazon candidate, and the IMDb value was chosen (rule `imdb_authoritative`).
Over all 45,517 movies, the IMDb value was chosen by rule for every genre and title, for 43,853 runtimes and 45,094 years. For 1,163 runtimes and 332 years there was a single candidate (rule `only_candidate`).
Implied by the row counts, 501 movies have no selected runtime and 91 no selected year.

`field_conflicts` compares IMDb and Amazon candidates as plain text, and the result is not an error rate:
genres differ in 90.5% of the 20,137 movies with two sources, years in 79.2% (35,689), titles in 52.8% (45,517) and runtimes in 44.4% (37,517).
The Harry Potter example shows why: Amazon titles carry the edition ("... (Blu-ray + DVD + Digital Copy Combo Pack)") and Amazon genres use another vocabulary ("Action & Adventure").
Why the years differ was not checked.

## 5. Use cases of lineage in this project

1. **Explain and audit a number.** From any count (movies per director, reviews per genre) go back to the pages and reviews behind it, and to the rule that merged them.
2. **Measure ETL losses.** The funnel shows where records drop out: pages without a crawl, non-movie pages, unmatched or ambiguous pages, duplicate reviews.
3. **Tune the matching.** Rejection reasons and unmerged pages point to the rule worth improving (the 9,462 exact-title ambiguities).
4. **Resolve conflicts between sources.** The candidates and the selection rule of each field show why IMDb or Amazon won.
5. **Impact analysis.** Changing a rule (for example the classifier or the review de-duplication) can be traced to the affected pages, movies and statistics.
6. **Compare engines.** The same lineage questions can be asked of the relational and graph stores to check that all three count the same way.

## 6. Limits

- Partial reviews and snapshots (see the top of this document).
- Spark's lineage reads the Parquet tables only; it does not trace back to the raw SNAP and HTML files beyond the `source_record` and `review_mapping` tables.
- Franchise detection is by title prefix; a series with another naming pattern needs another prefix.