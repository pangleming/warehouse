import io
import json
from decimal import Decimal

from .common import ROOT, SCHEMA, connect, sha256, write_json
from .queries import RATING_SQL, VERSION_SQL, fetch


def copy_csv(rows, columns):
    # Quote all non-NULL values. This preserves literal \\N, empty strings and newlines.
    stream = io.StringIO()
    for row in rows:
        fields = []
        for column in columns:
            value = row[column]
            if value is None:
                fields.append("\\N")
            else:
                value = str(value)
                if "\x00" in value:
                    raise ValueError(f"NUL byte in {column}; explicit repair required")
                fields.append('"' + value.replace('"', '""') + '"')
        stream.write(",".join(fields) + "\n")
    stream.seek(0)
    return stream


def verify(cursor, payload):
    counts = {}
    for table, records in payload["tables"].items():
        cursor.execute(f"SELECT count(*) FROM {SCHEMA}.{table}")
        counts[table] = cursor.fetchone()[0]
        if counts[table] != len(records):
            raise ValueError(f"Count mismatch: {table}")
    checks = []
    for ref in payload["references"]:
        result = fetch(cursor, RATING_SQL, (ref["movie_id"],))[0]
        versions = fetch(cursor, VERSION_SQL, (ref["movie_id"],))
        for field in ("included_product_count", "logical_review_count", "score_count", "score_sum"):
            if Decimal(str(result[field])) != Decimal(str(ref[field])):
                raise ValueError(f"Rating mismatch: {ref['movie_id']} {field}")
        if len(versions) != ref["version_count"]:
            raise ValueError("Version count mismatch")
        checks.append({"movie_id":ref["movie_id"],"version_count":len(versions),
                       "logical_review_count":result["logical_review_count"],
                       "score_sum":float(result["score_sum"]),"matched_baseline":True})
    return dict(table_counts=counts,movie_checks=checks)


def main():
    path = ROOT / "output/pilot.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    digest = sha256(path)
    connection = connect()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute((ROOT / "sql/01_pilot.sql").read_text(encoding="utf-8"))
                cursor.execute(f"SELECT payload_sha256 FROM {SCHEMA}.dataset WHERE singleton=1")
                existing = cursor.fetchone()
                if existing and existing[0] != digest:
                    raise ValueError("Different payload already loaded. Use a new namespace for a new snapshot.")
                if not existing:
                    for table, records in payload["tables"].items():
                        if records:
                            columns = list(records[0])
                            query = (f"COPY {SCHEMA}.{table} ({','.join(columns)}) FROM STDIN "
                                     "WITH CSV QUOTE '\"' ESCAPE '\"' NULL '\\N'")
                            cursor.copy_expert(query, copy_csv(records, columns))
                    cursor.execute(f"INSERT INTO {SCHEMA}.dataset VALUES(1,%s,%s)",
                                   (digest,json.dumps(payload["metadata"])))
                report = verify(cursor,payload)
                cursor.execute(f"GRANT USAGE ON SCHEMA {SCHEMA} TO a_reader")
                cursor.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {SCHEMA} TO a_reader")
                report.update(status="passed",already_loaded=bool(existing),payload_sha256=digest)
        write_json(ROOT / "output/load-verification.json",report)
        print(json.dumps(report,ensure_ascii=True,indent=2))
    finally:
        connection.close()


if __name__ == "__main__":
    main()
