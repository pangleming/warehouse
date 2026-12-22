"""Verify real openGauss COPY semantics, uniqueness and reader permissions."""
import json

import psycopg2

from .common import ROOT, connect, connection_options, write_json
from .load import copy_csv


def main():
    connection = connect()
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT version()")
            version = cursor.fetchone()[0]
            cursor.execute("CREATE TEMP TABLE copy_roundtrip(id INTEGER,value TEXT)")
            values = ['hello,"world"\nnext',"",None,"\\N","中文"]
            records = [{"id":i,"value":v} for i,v in enumerate(values)]
            cursor.copy_expert("COPY copy_roundtrip(id,value) FROM STDIN WITH CSV QUOTE '\"' ESCAPE '\"' NULL '\\N'",
                               copy_csv(records,["id","value"]))
            cursor.execute("SELECT value FROM copy_roundtrip ORDER BY id")
            assert [r[0] for r in cursor.fetchall()] == values
        connection.rollback()  # temporary verification table does not persist
        try:
            with connection.cursor() as cursor:
                cursor.execute("INSERT INTO dw_a_pilot.fact_review SELECT * FROM dw_a_pilot.fact_review LIMIT 1")
        except psycopg2.Error as error:
            assert error.pgcode == "23505", error.pgcode
        else:
            raise AssertionError("Duplicate fact was not rejected")
        finally:
            connection.rollback()
    finally:
        connection.close()
    reader = psycopg2.connect(**connection_options(readonly=True))
    try:
        try:
            with reader.cursor() as cursor:
                # Even if misconfigured, the predicate guarantees no data changes.
                cursor.execute("UPDATE dw_a_pilot.dataset SET singleton=singleton WHERE false")
        except psycopg2.Error as error:
            assert error.pgcode == "42501", error.pgcode
        else:
            raise AssertionError("Reader unexpectedly has UPDATE permission")
        finally:
            reader.rollback()
    finally:
        reader.close()
    report = dict(status="passed",database_version=version,copy_null_empty_literal_marker_multiline_unicode=True,
                  duplicate_fact_rejected=True,reader_update_denied=True)
    write_json(ROOT / "output/database-verification.json",report)
    print(json.dumps(report,ensure_ascii=True,indent=2))


if __name__ == "__main__":
    main()
