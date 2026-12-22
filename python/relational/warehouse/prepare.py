"""Verify the immutable baseline and export a deterministic, explicitly scoped pilot."""
import argparse
import json
import sqlite3
from datetime import datetime, timezone

from .common import ROOT, WORKSPACE, sha256, write_json

MOVIE_IDS = [
    "mov_12dc8313e263d19c24db89bb",  # Carousel
    "mov_55e80d1ddebc28d8b7dbe03b",  # White Oleander
    "mov_665999c0d56c97f3b9982b1e",  # Bandits
]


def rows(connection, query, params=()):
    return [dict(row) for row in connection.execute(query, params)]


def save_snapshot(path, payload):
    if path.exists():
        previous = json.loads(path.read_text(encoding="utf-8"))
        def comparable(value):
            return {**value,"metadata":{k:v for k,v in value["metadata"].items()
                                       if k != "exported_at_utc"}}
        if comparable(previous) == comparable(payload):
            payload = previous  # Preserve timestamp AND field order for a stable file hash.
    write_json(path,payload)
    return payload


def extract(connection, movie_ids):
    placeholders = ",".join("?" for _ in movie_ids)
    movies = rows(connection, f"""SELECT movie_id,canonical_title,release_year,
        works_first_release_date AS release_value,release_precision
        FROM Movie WHERE movie_id IN ({placeholders}) ORDER BY movie_id""", movie_ids)
    if len(movies) != len(set(movie_ids)):
        raise ValueError("Some requested movies do not exist")
    bridges = rows(connection, f"""SELECT movie_id,product_id,relation_type FROM ProductMovie
        WHERE movie_id IN ({placeholders}) ORDER BY movie_id,product_id""", movie_ids)
    products = sorted({r["product_id"] for r in bridges})
    if not products:
        raise ValueError("Selected movies have no product mappings")
    pp = ",".join("?" for _ in products)
    editions = rows(connection, f"""SELECT product_id,page_title,edition_format,
        product_class,sale_date FROM ProductEdition WHERE product_id IN ({pp})
        ORDER BY product_id""", products)
    # Resolve against ALL mappings, including mappings outside the sample.
    all_links = rows(connection, f"SELECT * FROM ProductMovie WHERE product_id IN ({pp})", products)
    singles = {}
    for product in products:
        links = [r for r in all_links if r["product_id"] == product]
        single = [r for r in links if r["relation_type"] == "single"]
        if single:
            if len(links) != 1:
                raise ValueError(f"Ambiguous single-movie mapping: {product}")
            singles[product] = single[0]["movie_id"]
    reviews = []
    for product, movie_id in sorted(singles.items()):
        reviews.extend(rows(connection, """SELECT l.logical_review_id,
            l.canonical_source_review_id, r.product_id,r.reviewer_id,r.score,
            r.helpful_votes,r.total_votes,r.review_time_unix,r.summary,r.review_text
            FROM Review r JOIN LogicalReview l ON l.logical_review_id=r.logical_review_id
            AND l.canonical_source_review_id=r.source_review_id
            WHERE r.product_id=? ORDER BY l.logical_review_id""", (product,)))
        for review in reviews:
            if review["product_id"] == product:
                review["movie_id"] = movie_id
    users, dates, sources, texts, facts = {}, {}, [], [], []
    for r in reviews:
        uid = r["reviewer_id"]
        if uid not in users:
            users[uid] = dict(connection.execute(
                "SELECT reviewer_id,profile_name FROM Reviewer WHERE reviewer_id=?", (uid,)).fetchone())
        timestamp = r["review_time_unix"]
        date_key = None
        if timestamp is not None:
            dt = datetime.fromtimestamp(timestamp, timezone.utc).date()
            date_key = int(dt.strftime("%Y%m%d"))
            dates[date_key] = dict(date_key=date_key,full_date=dt.isoformat(),year=dt.year,
                                   month=dt.month,quarter=(dt.month-1)//3+1,iso_weekday=dt.isoweekday())
        fact = {k: v for k, v in r.items() if k not in ("summary", "review_text")}
        fact["date_key"] = date_key
        facts.append(fact)
        texts.append(dict(logical_review_id=r["logical_review_id"],summary=r["summary"],review_text=r["review_text"]))
        sources.extend(rows(connection, """SELECT rm.logical_review_id,rm.source_review_id,
            rm.relation,s.file_sha256,s.record_ordinal,s.line_start,s.line_end
            FROM ReviewMapping rm JOIN SourceRecord s ON s.source_record_id=rm.source_review_id
            WHERE rm.logical_review_id=? ORDER BY rm.source_review_id""", (r["logical_review_id"],)))
    references = []
    for movie in movies:
        mid = movie["movie_id"]
        reference = dict(connection.execute("""SELECT movie_id,included_product_count,
            logical_review_count,score_count,score_sum FROM MovieRatingSummary WHERE movie_id=?""", (mid,)).fetchone())
        reference["version_count"] = sum(r["movie_id"] == mid for r in bridges)
        selected = [r for r in facts if r["movie_id"] == mid]
        valid_scores = [r["score"] for r in selected if r["score"] is not None and 1 <= r["score"] <= 5]
        actual = (len(selected), len(valid_scores), sum(valid_scores))
        expected = (reference["logical_review_count"], reference["score_count"], reference["score_sum"])
        if actual != expected:
            raise ValueError(f"Baseline rating reconciliation failed: {mid}: {actual} != {expected}")
        references.append(reference)
    return dict(tables=dict(dim_movie=movies,dim_product=editions,
        dim_reviewer=list(users.values()),dim_date=list(dates.values()),
        bridge_movie_product=bridges,fact_review=facts,review_text=texts,
        review_source_map=sources),references=references)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", type=str, default=str(WORKSPACE / "shared-data-packages/baseline-v1"))
    args = parser.parse_args()
    from pathlib import Path
    package = Path(args.package).resolve()
    manifest = json.loads((package / "manifest.json").read_text(encoding="utf-8"))
    entry = next(x for x in manifest["files"] if x["path"] == "data/target/amazon_movies.db")
    database = package / entry["path"]
    print("Verifying the 18.86 GiB baseline SHA256 (read-only)...", flush=True)
    if database.stat().st_size != entry["bytes"] or sha256(database) != entry["sha256"]:
        raise ValueError("Baseline checksum mismatch; export aborted")
    with sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1", uri=True) as connection:
        connection.row_factory = sqlite3.Row
        payload = extract(connection, MOVIE_IDS)
    payload["metadata"] = dict(dataset_version="baseline-v1",scope="pilot_3_movies",
        movie_ids=MOVIE_IDS,baseline_sha256=entry["sha256"],
        source_manifest_sha256=sha256(package / "manifest.json"),
        exported_at_utc=datetime.now(timezone.utc).isoformat(),
        rating_policy="canonical logical review; unique single-product mapping only; box sets excluded",
        counts={k:len(v) for k,v in payload["tables"].items()})
    payload = save_snapshot(ROOT / "output/pilot.json", payload)
    write_json(ROOT / "output/baseline-lock.json", payload["metadata"])
    print(json.dumps(payload["metadata"],ensure_ascii=True,indent=2))


if __name__ == "__main__":
    main()
