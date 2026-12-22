"""Exercise the running HTTP service and reconcile every pilot movie against SQLite references."""
import json
from decimal import Decimal

import httpx

from .common import ROOT, write_json


def main():
    payload = json.loads((ROOT / "output/pilot.json").read_text(encoding="utf-8"))
    checks = []
    with httpx.Client(base_url="http://127.0.0.1:8001",timeout=30,trust_env=False) as client:
        health = client.get("/health")
        health.raise_for_status()
        metadata = client.get("/metadata")
        metadata.raise_for_status()
        assert metadata.json()["baseline_sha256"] == payload["metadata"]["baseline_sha256"]
        for ref in payload["references"]:
            results = {}
            for qid in ("movie_versions","movie_rating"):
                response = client.post("/query",json={"query_id":qid,"params":{"movie_id":ref["movie_id"]}})
                response.raise_for_status()
                results[qid] = response.json()
            assert results["movie_versions"]["returned_rows"] == ref["version_count"]
            rating = results["movie_rating"]["rows"][0]
            for key in ("included_product_count","logical_review_count","score_count","score_sum"):
                assert Decimal(str(rating[key])) == Decimal(str(ref[key])), (key,rating,ref)
            checks.append({"movie_id":ref["movie_id"],"matched_baseline":True,"responses":results})
        assert client.post("/query",json={"query_id":"movie_rating","params":{"movie_id":"missing"}}).status_code == 404
        assert client.post("/query",json={"query_id":"raw_sql","params":{"movie_id":"x"}}).status_code == 422
        assert client.post("/query",json={"query_id":"movie_rating","params":{"movie_id":"' OR 1=1 --"}}).status_code == 404
    report = dict(status="passed",health=health.json(),movie_checks=checks,
                  invalid_query_rejected=True,unknown_movie_rejected=True,injection_literal_rejected=True,
                  note="Pilot validation only; timings are not a full-data benchmark.")
    write_json(ROOT / "output/api-verification.json",report)
    print(json.dumps(report,ensure_ascii=True,indent=2))


if __name__ == "__main__":
    main()
