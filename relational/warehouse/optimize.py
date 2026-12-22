import json
import time
from .common import ROOT,connect,sha256,write_json


def main():
    conn=connect()
    started=time.perf_counter()
    try:
        with conn:
            with conn.cursor() as c:
                c.execute('SELECT metadata_json FROM dw_a_v2.dataset WHERE singleton=1')
                metadata=json.loads(c.fetchone()[0])
                c.execute('CREATE SCHEMA IF NOT EXISTS opt_a_v2')
                c.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='opt_a_v2' AND table_name='snapshot'")
                existing=c.fetchone()[0]>0
                if existing:
                    c.execute('SELECT fingerprint,ddl_sha256 FROM opt_a_v2.snapshot')
                    if c.fetchone()!=(metadata['fingerprint'],sha256(ROOT/'sql/03_optimization.sql')):
                        raise ValueError('Optimization snapshot differs; use a new namespace')
                else:
                    c.execute((ROOT/'sql/03_optimization.sql').read_text(encoding='utf-8'))
                    c.execute('SELECT MIN(date_key)/10000,MAX(date_key)/10000 FROM dw_a_v2.fact_review')
                    lo,hi=map(int,c.fetchone())
                    bounds=[f'PARTITION p_unknown VALUES LESS THAN (0)',
                            f'PARTITION p_before VALUES LESS THAN ({lo}0101)']
                    bounds += [f'PARTITION p_{year} VALUES LESS THAN ({year+1}0101)' for year in range(lo,hi+1)]
                    bounds += ['PARTITION p_future VALUES LESS THAN (MAXVALUE)']
                    # Include a derived non-NULL partition key; original nullable date_key is preserved.
                    ddl='CREATE TABLE opt_a_v2.review_partitioned (LIKE dw_a_v2.fact_review INCLUDING DEFAULTS, partition_date_key INTEGER NOT NULL) PARTITION BY RANGE(partition_date_key) (\n'+',\n'.join(bounds)+');'
                    (ROOT/'sql/03_review_partitions.sql').write_text(ddl+'\n',encoding='utf-8')
                    c.execute(ddl)
                    c.execute('INSERT INTO opt_a_v2.review_partitioned SELECT f.*,COALESCE(date_key,-1) FROM dw_a_v2.fact_review f')
                    c.execute('CREATE INDEX idx_opt_partition_date ON opt_a_v2.review_partitioned(partition_date_key) LOCAL')
                    c.execute('CREATE TABLE opt_a_v2.snapshot(fingerprint TEXT PRIMARY KEY,ddl_sha256 TEXT NOT NULL)')
                    c.execute('INSERT INTO opt_a_v2.snapshot VALUES(%s,%s)',(metadata['fingerprint'],sha256(ROOT/'sql/03_optimization.sql')))
                c.execute('SELECT COUNT(*),SUM(score) FROM dw_a_v2.fact_review')
                reference=c.fetchone()
                for table in ('review_unindexed','review_partitioned'):
                    c.execute(f'SELECT COUNT(*),SUM(score) FROM opt_a_v2.{table}')
                    assert c.fetchone()==reference,table
                c.execute('SELECT SUM(logical_review_count),SUM(score_count),SUM(score_sum) FROM opt_a_v2.movie_rating')
                assert c.fetchone()==(metadata['eligible_movie_review_count'],metadata['eligible_movie_score_count'],metadata['eligible_movie_score_sum'])
                c.execute('GRANT USAGE ON SCHEMA opt_a_v2 TO a_reader; GRANT SELECT ON ALL TABLES IN SCHEMA opt_a_v2 TO a_reader')
        conn.autocommit=True
        with conn.cursor() as c:
            for table in ('movie_rating','movie_credit','review_unindexed','review_partitioned'):
                c.execute(f'ANALYZE opt_a_v2.{table}')
            c.execute("SELECT c.relname,pg_total_relation_size(c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='opt_a_v2' AND c.relkind='r'")
            sizes=dict(c.fetchall())
        report=dict(status='passed',fingerprint=metadata['fingerprint'],reused=existing,
                    build_seconds=round(time.perf_counter()-started,3),storage_bytes=sizes,
                    review_copies_match_source=True,aggregate_totals_match=True,
                    refresh_policy='Immutable snapshot; rebuild under a new namespace when source fingerprint changes')
        write_json(ROOT/'output/optimization-build.json',report)
        print(json.dumps(report,indent=2))
    finally:
        conn.close()


if __name__=='__main__':
    main()
