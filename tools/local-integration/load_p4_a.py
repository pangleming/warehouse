"""Transactional openGauss delta application with durable undo rows and batch ledger."""
import csv,json,os,sys
from p4_release import *
from task_lock import exclusive
from run_service import environment
os.environ.update(environment())
sys.path.insert(0,str(CODE/'relational'))
from warehouse.common import connect

STAGE=REL/'a-staging'
BACKUP=REL/'backups/a'


def equal_join(columns,left='s',right='d'):
    return ' AND '.join(f'{left}.{column}={right}.{column}' for column in columns)


def backup_table(c,name,select):
    c.execute("SELECT COUNT(*) FROM pg_tables WHERE schemaname='p4_delta' AND tablename=%s",(name,))
    if not c.fetchone()[0]:c.execute('CREATE TABLE p4_delta.'+name+' AS '+select)


def upsert(c,target,select,keys,columns):
    assignments=','.join(f'{col}=d.{col}' for col in columns if col not in keys)
    if assignments:c.execute(f'WITH desired AS ({select}) UPDATE {target} s SET {assignments} FROM desired d WHERE '+equal_join(keys))
    c.execute(f'WITH desired AS ({select}) INSERT INTO {target} SELECT '+','.join('d.'+col for col in columns)+f' FROM desired d WHERE NOT EXISTS(SELECT 1 FROM {target} s WHERE '+equal_join(keys)+')')


def refresh(c,metadata,manifest):
    phase('a',detail='Apply typed dimensions, bridges and new review facts')
    movie_cols=['movie_id','canonical_title','original_title','release_year','release_precision','runtime_minutes','title_type','imdb_rating','is_movie_eligible']
    upsert(c,'dw_a_v2.dim_movie',"""SELECT s.movie_id,s.primary_title AS canonical_title,s.original_title,
      CAST(s.start_year AS INTEGER) AS release_year,CASE WHEN s.start_year IS NULL THEN NULL ELSE 'year' END AS release_precision,
      CAST(s.runtime_minutes AS INTEGER) AS runtime_minutes,s.title_type,s.imdb_rating,s.title_type='movie' AS is_movie_eligible
      FROM src_a_v2.movie s JOIN p4_delta.movie d ON d.movie_id=s.movie_id""",['movie_id'],movie_cols)
    pcols=manifest['tables']['person']['columns'][:-1]
    upsert(c,'dw_a_v2.dim_person',"SELECT "+','.join('s.'+x for x in pcols)+" FROM src_a_v2.person s JOIN p4_delta.person d ON d.person_id=s.person_id WHERE d._action<>'reference'",['person_id'],pcols)
    c.execute('''INSERT INTO dw_a_v2.dim_product SELECT product_id,title,media_format,format_values,studio,
                 release_date_raw,amazon_rating,breadcrumb,source_record_id,source,FALSE FROM p4_delta.product''')
    for source,target in [('product_movie','bridge_movie_product'),('movie_person','bridge_movie_person')]:
        cols=manifest['tables'][source]['columns'][:-1]
        c.execute('INSERT INTO dw_a_v2.'+target+' SELECT '+','.join(cols)+" FROM p4_delta."+source+" WHERE _action='insert'")
    c.execute('INSERT INTO dw_a_v2.dim_genre SELECT DISTINCT d.genre FROM p4_delta.new_genres d WHERE NOT EXISTS(SELECT 1 FROM dw_a_v2.dim_genre s WHERE s.genre=d.genre)')
    c.execute('INSERT INTO dw_a_v2.bridge_movie_genre SELECT * FROM p4_delta.new_genres')
    dates="""SELECT DISTINCT CAST(to_char(to_timestamp(review_time) AT TIME ZONE 'UTC','YYYYMMDD') AS INTEGER) AS date_key,
      CAST(to_timestamp(review_time) AT TIME ZONE 'UTC' AS DATE) AS full_date,
      CAST(EXTRACT(YEAR FROM to_timestamp(review_time) AT TIME ZONE 'UTC') AS INTEGER) AS year,
      CAST(EXTRACT(MONTH FROM to_timestamp(review_time) AT TIME ZONE 'UTC') AS INTEGER) AS month,
      CAST(EXTRACT(QUARTER FROM to_timestamp(review_time) AT TIME ZONE 'UTC') AS INTEGER) AS quarter,
      CAST(EXTRACT(ISODOW FROM to_timestamp(review_time) AT TIME ZONE 'UTC') AS INTEGER) AS iso_weekday
      FROM p4_delta.review WHERE review_time IS NOT NULL"""
    c.execute('WITH dates AS ('+dates+') INSERT INTO dw_a_v2.dim_date SELECT * FROM dates d WHERE NOT EXISTS(SELECT 1 FROM dw_a_v2.dim_date s WHERE s.date_key=d.date_key)')
    c.execute('''INSERT INTO dw_a_v2.product_movie_resolution
      SELECT p.product_id,COUNT(b.movie_id),CASE WHEN COUNT(b.movie_id)=1
      AND MAX(CASE WHEN b.supports_bundle THEN 1 ELSE 0 END)=0
      AND MAX(CASE WHEN m.is_movie_eligible THEN 1 ELSE 0 END)=1 THEN MIN(b.movie_id) ELSE NULL END
      FROM p4_delta.product p LEFT JOIN dw_a_v2.bridge_movie_product b ON b.product_id=p.product_id
      LEFT JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id GROUP BY p.product_id''')
    c.execute('''INSERT INTO dw_a_v2.fact_review
      SELECT r.review_id,r.product_id,r.reviewer_id,r.score,r.helpfulness,CAST(r.review_time AS BIGINT),r.review_datetime,
      CAST(to_char(to_timestamp(r.review_time) AT TIME ZONE 'UTC','YYYYMMDD') AS INTEGER),pm.eligible_movie_id,
      CASE WHEN r.score BETWEEN 1 AND 5 THEN TRUE ELSE FALSE END
      FROM p4_delta.review r JOIN dw_a_v2.product_movie_resolution pm ON pm.product_id=r.product_id''')
    c.execute('INSERT INTO dw_a_v2.review_text SELECT review_id,summary,review_text FROM p4_delta.review')
    c.execute('CREATE VIEW p4_delta.new_fact_review AS SELECT f.* FROM dw_a_v2.fact_review f JOIN p4_delta.review r ON r.review_id=f.logical_review_id')
    for name in ('review_unindexed','review_partitioned'):
        extra=',COALESCE(date_key,-1)' if name=='review_partitioned' else ''
        c.execute('INSERT INTO opt_a_v2.'+name+' SELECT f.*'+extra+' FROM p4_delta.new_fact_review f')
    phase('a',detail='Refresh affected movie ratings and collaboration credits')
    c.execute('DELETE FROM opt_a_v2.movie_rating WHERE movie_id IN(SELECT movie_id FROM p4_delta.movie)')
    c.execute('''INSERT INTO opt_a_v2.movie_rating
      SELECT m.movie_id,COUNT(f.logical_review_id),COUNT(CASE WHEN f.score_valid THEN 1 END),
      COALESCE(SUM(CASE WHEN f.score_valid THEN f.score END),0),AVG(CASE WHEN f.score_valid THEN f.score END),
      COUNT(CASE WHEN f.score_valid AND f.score>=4 THEN 1 END)
      FROM dw_a_v2.dim_movie m JOIN p4_delta.movie d ON d.movie_id=m.movie_id
      LEFT JOIN dw_a_v2.fact_review f ON f.movie_id=m.movie_id GROUP BY m.movie_id''')
    c.execute('''INSERT INTO opt_a_v2.movie_credit
      SELECT DISTINCT b.movie_id,b.person_id,CASE WHEN b.role IN('actor','actress') THEN 'actor' ELSE 'director' END
      FROM p4_delta.movie_person b JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id
      WHERE b._action='insert' AND m.is_movie_eligible AND b.role IN('actor','actress','director')
      AND NOT EXISTS(SELECT 1 FROM opt_a_v2.movie_credit s WHERE s.movie_id=b.movie_id AND s.person_id=b.person_id
      AND s.credit_role=CASE WHEN b.role IN('actor','actress') THEN 'actor' ELSE 'director' END)''')
    definitions={
      'review_daily':'''SELECT date_key,COUNT(*),COUNT(CASE WHEN score_valid THEN 1 END),
        COALESCE(SUM(CASE WHEN score_valid THEN score END),0) FROM dw_a_v2.fact_review WHERE movie_id IS NOT NULL GROUP BY date_key''',
      'review_scope':'''SELECT CASE WHEN movie_id IS NULL THEN 'review_of_unmapped_product' ELSE 'mapped_to_movie' END,COUNT(*) FROM dw_a_v2.fact_review GROUP BY 1''',
      'classification_scope':'''WITH types AS(SELECT b.product_id,COUNT(DISTINCT m.title_type) AS n,MIN(m.title_type) AS t
        FROM dw_a_v2.bridge_movie_product b JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id GROUP BY b.product_id)
        SELECT CASE WHEN t.product_id IS NULL THEN 'unmapped' WHEN t.n>1 THEN 'mixed' ELSE t.t END,COUNT(*)
        FROM dw_a_v2.fact_review f LEFT JOIN types t ON t.product_id=f.product_id GROUP BY 1'''}
    for name,sql in definitions.items():
        c.execute('TRUNCATE opt_a_v2.'+name);c.execute('INSERT INTO opt_a_v2.'+name+' '+sql)
    facts=json.loads((RUNTIME/'classification-facts.json').read_text(encoding='utf-8'))
    c.execute('TRUNCATE opt_a_v2.classification_counts')
    c.executemany('INSERT INTO opt_a_v2.classification_counts VALUES(%s,%s)',sorted(facts['counts'].items()))
    c.execute('SELECT COUNT(*),COUNT(CASE WHEN score_valid THEN 1 END),COALESCE(SUM(CASE WHEN score_valid THEN score END),0) FROM dw_a_v2.fact_review WHERE movie_id IS NOT NULL')
    eligible,scored,total=c.fetchone()
    c.execute('SELECT title_type,COUNT(*) FROM dw_a_v2.dim_movie GROUP BY title_type')
    types=dict(c.fetchall())
    metadata.update(dataset_version=VERSION,fingerprint=manifest['fingerprint'],base_fingerprint=metadata['fingerprint'],
                    source_manifest_sha256=sha(WAREHOUSE/'_manifest.json'),delta_fingerprint=manifest['fingerprint'],
                    title_type_counts=types,eligible_movie_review_count=eligible,
                    eligible_movie_score_count=scored,eligible_movie_score_sum=float(total))
    counts={}
    for name in manifest['tables']:
        c.execute('SELECT COUNT(*) FROM src_a_v2.'+name);counts[name]=c.fetchone()[0]
    metadata['counts']=counts
    c.execute('UPDATE dw_a_v2.dataset SET metadata_json=%s WHERE singleton=1',(json.dumps(metadata),))
    c.execute('UPDATE opt_a_v2.snapshot SET fingerprint=%s',(manifest['fingerprint'],))
    c.execute('GRANT USAGE ON SCHEMA src_a_v2,dw_a_v2,opt_a_v2 TO a_reader; GRANT SELECT ON ALL TABLES IN SCHEMA src_a_v2,dw_a_v2,opt_a_v2 TO a_reader')
    return metadata


def verify(c,manifest,metadata):
    counts={}
    for name,item in manifest['tables'].items():
        c.execute('SELECT COUNT(*) FROM src_a_v2.'+name);counts[name]=c.fetchone()[0]
        expected=metadata['counts'][name]
        if counts[name]!=expected:raise ValueError('Source count mismatch '+name)
    assert counts['review']==6534434 and counts['source_record']==6742159
    reference_sum=None
    for table in ('dw_a_v2.fact_review','dw_a_v2.review_text','opt_a_v2.review_unindexed','opt_a_v2.review_partitioned'):
        c.execute('SELECT COUNT(*),COALESCE(SUM(score),0) FROM '+table if 'review_text' not in table else 'SELECT COUNT(*) FROM '+table)
        row=c.fetchone();assert row[0]==6534434,(table,row)
        if len(row)>1:
            if reference_sum is None:reference_sum=row[1]
            else:assert row[1]==reference_sum,(table,row)
    c.execute('SELECT SUM(logical_review_count),SUM(score_count),SUM(score_sum) FROM opt_a_v2.review_daily');daily=c.fetchone()
    assert tuple(float(v) for v in daily)==tuple(float(metadata[k]) for k in ('eligible_movie_review_count','eligible_movie_score_count','eligible_movie_score_sum'))
    c.execute('SELECT SUM(logical_review_count),SUM(score_count),SUM(score_sum) FROM opt_a_v2.movie_rating')
    assert tuple(float(v) for v in c.fetchone())==tuple(float(v) for v in daily)
    c.execute('SELECT COUNT(*) FROM dw_a_v2.dim_movie');assert c.fetchone()[0]==50129
    c.execute('SELECT COUNT(*) FROM dw_a_v2.dim_person');assert c.fetchone()[0]==303146
    c.execute('SELECT COUNT(*) FROM dw_a_v2.dim_product');assert c.fetchone()[0]==207720
    c.execute('SELECT COUNT(*) FROM dw_a_v2.bridge_movie_person');assert c.fetchone()[0]==856968
    return counts


def main():
    manifest=json.loads((STAGE/'manifest.json').read_text(encoding='utf-8'))
    if manifest['fingerprint']!=identity()['fingerprint']:raise ValueError('Staging identity mismatch')
    BACKUP.mkdir(parents=True,exist_ok=True)
    conn=connect()
    try:
        with conn.cursor() as c:
            c.execute('SET statement_timeout=0')
            c.execute('CREATE SCHEMA IF NOT EXISTS p4_delta')
            c.execute('CREATE TABLE IF NOT EXISTS p4_delta.batches(fingerprint TEXT PRIMARY KEY,status TEXT NOT NULL)')
            c.execute('SELECT status FROM p4_delta.batches WHERE fingerprint=%s',(manifest['fingerprint'],));done=c.fetchone()
            if done and done[0]=='complete':
                c.execute('SELECT metadata_json FROM dw_a_v2.dataset WHERE singleton=1');metadata=json.loads(c.fetchone()[0])
                report=verify(c,manifest,metadata);phase('a','complete',reused=True,source_counts=report);return
            c.execute('SELECT metadata_json FROM dw_a_v2.dataset WHERE singleton=1');old=json.loads(c.fetchone()[0])
            expected=json.loads((CODE/'relational/output/package-lock.json').read_text(encoding='utf-8'))['fingerprint']
            if old['fingerprint']!=expected:raise ValueError('A database is not the reviewed baseline')
            for name,count in old['counts'].items():
                c.execute('SELECT COUNT(*) FROM src_a_v2.'+name)
                if c.fetchone()[0]!=count:raise ValueError('Unexpected initial source count: '+name)
            c.execute('CREATE TABLE IF NOT EXISTS p4_delta.staging(table_name TEXT PRIMARY KEY,sha256 TEXT NOT NULL,rows BIGINT NOT NULL)')
        conn.commit()
        for name,item in manifest['tables'].items():
            phase('a',table=name,detail='Stage action-tagged CSV')
            path=STAGE/f'{name}.csv'
            if sha(path)!=item['sha256']:raise ValueError('CSV changed: '+name)
            with conn,conn.cursor() as c:
                c.execute('SELECT sha256,rows FROM p4_delta.staging WHERE table_name=%s',(name,));before=c.fetchone()
                if before:
                    if before!=(item['sha256'],item['rows']):raise ValueError('CSV checkpoint mismatch')
                    continue
                c.execute('CREATE TABLE p4_delta.'+name+' (LIKE src_a_v2.'+name+')')
                c.execute('ALTER TABLE p4_delta.'+name+' ADD COLUMN _action TEXT')
                with path.open(encoding='utf-8',newline='') as handle:
                    c.copy_expert('COPY p4_delta.'+name+" FROM STDIN WITH CSV QUOTE '\"' ESCAPE '\"' NULL '\\N'",handle)
                c.execute('SELECT COUNT(*) FROM p4_delta.'+name)
                if c.fetchone()[0]!=item['rows']:raise ValueError('Staging count mismatch')
                c.execute('INSERT INTO p4_delta.staging VALUES(%s,%s,%s)',(name,item['sha256'],item['rows']))
        with conn,conn.cursor() as c:
            backup_table(c,'before_dataset','SELECT * FROM dw_a_v2.dataset')
            backup_table(c,'before_opt_snapshot','SELECT * FROM opt_a_v2.snapshot')
            for name,item in manifest['tables'].items():
                if not item['actions'].get('update'):continue
                backup_table(c,'undo_'+name,'SELECT s.* FROM src_a_v2.'+name+' s JOIN p4_delta.'+name+' d ON '+equal_join(item['primary_key'])+" WHERE d._action='update'")
        with conn.cursor() as c:
            c.execute("SELECT tablename FROM pg_tables WHERE schemaname='p4_delta' AND (tablename LIKE 'undo_%' OR tablename LIKE 'before_%')")
            for (table,) in c.fetchall():
                path=BACKUP/(table+'.csv')
                if not path.exists():
                    with path.open('w',encoding='utf-8',newline='') as handle:c.copy_expert('COPY p4_delta.'+table+' TO STDOUT WITH CSV',handle)
        conn.commit()
        save(BACKUP/'metadata-before.json',old)
        with conn,conn.cursor() as c:
            c.execute('SELECT COUNT(*) FROM src_a_v2.product s JOIN p4_delta.product d ON d.product_id=s.product_id')
            assert c.fetchone()[0]==0,'New ASINs already exist in A'
            for name,item in manifest['tables'].items():
                cols=item['columns'][:-1]
                if item['actions'].get('update'):
                    assignments=','.join(col+'=d.'+col for col in cols if col not in item['primary_key'])
                    c.execute('UPDATE src_a_v2.'+name+' s SET '+assignments+' FROM p4_delta.'+name+' d WHERE '+equal_join(item['primary_key'])+" AND d._action='update'")
                if item['actions'].get('insert'):
                    c.execute('INSERT INTO src_a_v2.'+name+' SELECT '+','.join(cols)+' FROM p4_delta.'+name+" WHERE _action='insert'")
            c.execute('CREATE TABLE p4_delta.new_genres(movie_id TEXT,genre TEXT)')
            if sha(STAGE/'genres.csv')!=manifest['genres_sha256']:raise ValueError('Genre CSV changed')
            with (STAGE/'genres.csv').open(encoding='utf-8',newline='') as handle:c.copy_expert('COPY p4_delta.new_genres FROM STDIN WITH CSV',handle)
            metadata=refresh(c,dict(old),manifest)
            expected_counts={name:old['counts'][name]+item['actions'].get('insert',0) for name,item in manifest['tables'].items()}
            if metadata['counts']!=expected_counts:raise ValueError('Source insert totals do not reconcile')
            counts=verify(c,manifest,metadata)
            c.execute('INSERT INTO p4_delta.batches VALUES(%s,%s)',(manifest['fingerprint'],'complete'))
        conn.autocommit=True
        with conn.cursor() as c:
            for schema in ('src_a_v2','dw_a_v2','opt_a_v2'):
                c.execute('SELECT tablename FROM pg_tables WHERE schemaname=%s',(schema,))
                for (table,) in c.fetchall():c.execute('ANALYZE '+schema+'.'+table)
        save(REL/'a-load-verification.json',dict(status='passed',fingerprint=manifest['fingerprint'],source_counts=counts,metadata=metadata,transaction_committed=True))
        phase('a','complete',review_rows=counts['review'])
    except BaseException:
        conn.rollback();phase('a','failed',detail='Uncommitted source/model/statistics changes rolled back; staging/undo preserved');raise
    finally:conn.close()


if __name__=='__main__':
    with exclusive(REL/'a-load.lock'):main()
