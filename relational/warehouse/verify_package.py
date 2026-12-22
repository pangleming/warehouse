"""Check source-to-model conservation and real database permissions without changing data."""
import json
import psycopg2
from .common import ROOT,connect,connection_options,write_json


def main():
    lock = json.loads((ROOT/'output/package-lock.json').read_text(encoding='utf-8'))
    checks = {}
    conn = connect(readonly=True)
    try:
        with conn:
            with conn.cursor() as c:
                c.execute("SELECT version()")
                version = c.fetchone()[0]
                sql_checks = {
                    'review_text_matches_source': """SELECT COUNT(*) FROM (
                       (SELECT logical_review_id,summary,review_text FROM dw_a_v2.review_text
                        EXCEPT SELECT review_id,summary,review_text FROM src_a_v2.review)
                       UNION ALL
                       (SELECT review_id,summary,review_text FROM src_a_v2.review
                        EXCEPT SELECT logical_review_id,summary,review_text FROM dw_a_v2.review_text)) d""",
                    'no_non_movie_review_attribution': """SELECT COUNT(*) FROM dw_a_v2.fact_review f
                       JOIN dw_a_v2.dim_movie m ON m.movie_id=f.movie_id WHERE NOT m.is_movie_eligible""",
                    'no_ambiguous_review_attribution': """SELECT COUNT(*) FROM dw_a_v2.fact_review f
                       JOIN dw_a_v2.product_movie_resolution p ON p.product_id=f.product_id
                       WHERE f.movie_id IS NOT NULL AND p.mapping_count<>1""",
                    'utc_date_matches_unix': """SELECT COUNT(*) FROM dw_a_v2.fact_review f
                       JOIN dw_a_v2.dim_date d ON d.date_key=f.date_key
                       WHERE d.full_date<>CAST(to_timestamp(f.review_time_unix) AT TIME ZONE 'UTC' AS DATE)""",
                    'source_mapping_matches_review': """SELECT COUNT(*) FROM src_a_v2.review_mapping rm
                       LEFT JOIN dw_a_v2.fact_review f ON f.logical_review_id=rm.logical_review_id
                       WHERE f.logical_review_id IS NULL OR f.product_id<>rm.product_id OR f.reviewer_id<>rm.reviewer_id"""
                }
                for name,sql in sql_checks.items():
                    c.execute(sql)
                    assert c.fetchone()[0]==0,name
                    checks[name] = True
                c.execute('SELECT COUNT(*) FROM dw_a_v2.dim_product WHERE metadata_missing')
                assert c.fetchone()[0]==lock['metadata']['unregistered_review_product_ids']
                checks['missing_products_explicitly_preserved'] = True
                c.execute('SELECT COUNT(*),SUM(score) FROM dw_a_v2.fact_review')
                count,total = c.fetchone()
                assert count==lock['tables']['review']['rows']
                assert total==lock['metadata']['review_score_sum']
                checks['all_reviews_and_raw_scores_preserved'] = True
    finally:
        conn.close()
    reader = psycopg2.connect(**connection_options(readonly=True))
    try:
        try:
            with reader.cursor() as c:
                c.execute('UPDATE dw_a_v2.fact_review SET score=score WHERE false')
        except psycopg2.Error as e:
            assert e.pgcode=='42501'
            checks['reader_update_denied'] = True
        else:
            raise AssertionError('Reader has UPDATE permission')
        finally:
            reader.rollback()
    finally:
        reader.close()
    report = dict(status='passed',database_version=version,fingerprint=lock['fingerprint'],checks=checks)
    write_json(ROOT/'output/package-database-verification.json',report)
    print(json.dumps(report,indent=2))


if __name__=='__main__':
    main()
