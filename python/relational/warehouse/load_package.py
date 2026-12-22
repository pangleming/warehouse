"""Checkpoint source tables, then atomically build and validate the warehouse."""
import json
import re
import time
from decimal import Decimal

from .common import ROOT,connect,sha256,write_json
from .load import copy_csv


def verify(cursor,lock):
    counts = {}
    for name,spec in lock['tables'].items():
        cursor.execute(f'SELECT COUNT(*) FROM src_a_v2.{name}')
        count = cursor.fetchone()[0]
        if count != spec['rows']:
            raise ValueError(f'Source count mismatch: {name}')
        counts[name] = count
    for name,expected in [('dim_movie',counts['movie']),('fact_review',counts['review']),
                          ('dim_person',counts['person']),('bridge_movie_person',counts['movie_person'])]:
        cursor.execute(f'SELECT COUNT(*) FROM dw_a_v2.{name}')
        if cursor.fetchone()[0] != expected:
            raise ValueError(f'Model count mismatch: {name}')
    cursor.execute('SELECT COUNT(*),SUM(score) FROM dw_a_v2.fact_review WHERE movie_id IS NOT NULL AND score_valid')
    count,total = cursor.fetchone()
    if count != lock['metadata']['eligible_movie_score_count'] or Decimal(str(total or 0)) != Decimal(str(lock['metadata']['eligible_movie_score_sum'])):
        raise ValueError('Eligible score reconciliation failed')
    checks = []
    for ref in lock['references']:
        cursor.execute('SELECT COUNT(*),COUNT(CASE WHEN score_valid THEN 1 END),COALESCE(SUM(CASE WHEN score_valid THEN score END),0) FROM dw_a_v2.fact_review WHERE movie_id=%s',(ref['movie_id'],))
        result = cursor.fetchone()
        if tuple(map(lambda x:Decimal(str(x)),result)) != tuple(Decimal(str(ref[k])) for k in ('logical_review_count','score_count','score_sum')):
            raise ValueError(f'Movie mismatch {ref}')
        cursor.execute('SELECT COUNT(*) FROM dw_a_v2.bridge_movie_product WHERE movie_id=%s',(ref['movie_id'],))
        if cursor.fetchone()[0] != ref['version_count']:
            raise ValueError('Version count mismatch')
        checks.append(dict(movie_id=ref['movie_id'],matched=True))
    cursor.execute('SELECT COUNT(*) FROM dw_a_v2.dim_movie WHERE is_movie_eligible')
    if cursor.fetchone()[0] != lock['metadata']['title_type_counts'].get('movie',0):
        raise ValueError('Movie filter mismatch')
    return dict(source_counts=counts,reference_checks=checks,eligible_score_count=count,eligible_score_sum=total)


def main():
    lock = json.loads((ROOT/'output/package-lock.json').read_text(encoding='utf-8'))
    source_ddl = ['-- Generated from the verified Parquet schemas; snapshot '+lock['fingerprint'],
                  'CREATE SCHEMA IF NOT EXISTS src_a_v2;']
    for name,spec in lock['tables'].items():
        source_ddl.append('CREATE TABLE src_a_v2.'+name+'(\n    '+
                          ',\n    '.join(f'{col} {dtype}' for col,dtype in spec['columns'])+'\n);')
    (ROOT/'sql/02_package_source.sql').write_text('\n\n'.join(source_ddl)+'\n',encoding='utf-8')
    started = time.perf_counter()
    conn = connect()
    try:
        with conn:
            with conn.cursor() as c:
                c.execute('CREATE SCHEMA IF NOT EXISTS src_a_v2; CREATE SCHEMA IF NOT EXISTS dw_a_v2')
                c.execute('CREATE TABLE IF NOT EXISTS src_a_v2.load_state(table_name TEXT PRIMARY KEY,fingerprint TEXT NOT NULL,row_count BIGINT NOT NULL)')
                c.execute('CREATE TABLE IF NOT EXISTS src_a_v2.snapshot(singleton INTEGER PRIMARY KEY,fingerprint TEXT NOT NULL)')
                c.execute('SELECT fingerprint FROM src_a_v2.snapshot WHERE singleton=1')
                previous = c.fetchone()
                if previous and previous[0] != lock['fingerprint']:
                    raise ValueError('Different snapshot exists; use new namespace')
                if not previous:
                    c.execute('INSERT INTO src_a_v2.snapshot VALUES(1,%s)',(lock['fingerprint'],))
        for name,spec in lock['tables'].items():
            path = ROOT/f'runtime/package/{name}.csv'
            if sha256(path) != spec['csv_sha256']:
                raise ValueError(f'COPY file checksum mismatch: {name}')
            with conn:
                with conn.cursor() as c:
                    c.execute('SELECT fingerprint,row_count FROM src_a_v2.load_state WHERE table_name=%s',(name,))
                    previous = c.fetchone()
                    if previous:
                        if previous != (spec['source_sha256'],spec['rows']):
                            raise ValueError(f'Checkpoint mismatch: {name}')
                        c.execute(f'SELECT COUNT(*) FROM src_a_v2.{name}')
                        if c.fetchone()[0] != spec['rows']:
                            raise ValueError(f'Checkpoint count mismatch: {name}')
                        print(f'Reused {name}',flush=True)
                        continue
                    columns = ','.join(f'{col} {dtype}' for col,dtype in spec['columns'])
                    c.execute(f'CREATE TABLE src_a_v2.{name}({columns})')
                    with path.open(encoding='utf-8',newline='') as handle:
                        c.copy_expert(f"COPY src_a_v2.{name} FROM STDIN WITH CSV QUOTE '\"' ESCAPE '\"' NULL '\\N'",handle)
                    c.execute(f'SELECT COUNT(*) FROM src_a_v2.{name}')
                    if c.fetchone()[0] != spec['rows']:
                        raise ValueError(f'Load count mismatch: {name}')
                    c.execute('INSERT INTO src_a_v2.load_state VALUES(%s,%s,%s)',(name,spec['source_sha256'],spec['rows']))
            print(f'Loaded {name}: {spec["rows"]:,}',flush=True)
        with conn:
            with conn.cursor() as c:
                c.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='dw_a_v2' AND table_name='dataset'")
                complete = c.fetchone()[0]>0
                if not complete:
                    print('Building typed warehouse model...',flush=True)
                    c.execute((ROOT/'sql/02_package_model.sql').read_text(encoding='utf-8'))
                    c.execute('SELECT movie_id,genres FROM src_a_v2.movie')
                    genres = sorted({(mid,g.strip()) for mid,text in c.fetchall() for g in (text or '').split(',') if g.strip() and g.strip()!='\\N'})
                    c.copy_expert("COPY dw_a_v2.bridge_movie_genre FROM STDIN WITH CSV QUOTE '\"' ESCAPE '\"' NULL '\\N'",
                                  copy_csv([dict(movie_id=m,genre=g) for m,g in genres],['movie_id','genre']))
                    c.execute('INSERT INTO dw_a_v2.dim_genre SELECT DISTINCT genre FROM dw_a_v2.bridge_movie_genre')
                    c.execute('ALTER TABLE dw_a_v2.bridge_movie_genre ADD FOREIGN KEY(genre) REFERENCES dw_a_v2.dim_genre(genre)')
                report = verify(c,lock)
                if not complete:
                    c.execute('CREATE TABLE dw_a_v2.dataset(singleton INTEGER PRIMARY KEY,metadata_json TEXT NOT NULL)')
                    metadata = dict(lock['metadata'],fingerprint=lock['fingerprint'],counts={k:v['rows'] for k,v in lock['tables'].items()})
                    c.execute('INSERT INTO dw_a_v2.dataset VALUES(1,%s)',(json.dumps(metadata),))
                c.execute('GRANT USAGE ON SCHEMA src_a_v2,dw_a_v2 TO a_reader; GRANT SELECT ON ALL TABLES IN SCHEMA src_a_v2,dw_a_v2 TO a_reader')
        # openGauss ANALYZE requires autocommit, outside an explicit transaction.
        conn.autocommit = True
        with conn.cursor() as c:
            c.execute("SELECT tablename FROM pg_tables WHERE schemaname='dw_a_v2'")
            for (table,) in c.fetchall():
                c.execute(f'ANALYZE dw_a_v2.{table}')
        report.update(status='passed',fingerprint=lock['fingerprint'],already_built=complete,
                      elapsed_seconds=round(time.perf_counter()-started,2))
        write_json(ROOT/'output/package-load-verification.json',report)
        print(json.dumps(report,indent=2,default=str))
    finally:
        conn.close()


if __name__ == '__main__':
    main()
