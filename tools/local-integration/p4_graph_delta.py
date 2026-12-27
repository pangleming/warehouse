"""Checkpointed MERGE load and exact affected statistics for the P4 graph delta."""
import json,sys,hashlib
from pathlib import Path
from collections import Counter
from datetime import datetime,timezone
import pyarrow.parquet as pq
from neo4j import Query
sys.path.insert(0,'/app/python/graph_c')
import load_graph as graph

DATA=Path('/delta')
OUT=Path('/runtime/p4-graph-load.json')
STATS=Path('/runtime/query-repair-graph.json')
MANIFEST=Path('/dataset/full/warehouse/_manifest.json')


def main():
    delta=json.loads((DATA/'_manifest.json').read_text())
    fingerprint=delta['fingerprint']
    state=json.loads(OUT.read_text()) if OUT.exists() else dict(status='loading',fingerprint=fingerprint,completed={})
    if state['fingerprint']!=fingerprint:raise ValueError('Another graph delta already recorded')
    if state['status']=='complete':print('P4 graph already loaded and verified');return
    def save():
        state['updated_at']=datetime.now(timezone.utc).isoformat();OUT.write_text(json.dumps(state,indent=2))
    with graph.connect() as driver,driver.session(database=graph.database()) as session:
        if 'before' not in state:
            before={}
            for table,(label,_) in graph.NODES.items():before[table]=session.run(f'MATCH(n:{label}) RETURN count(n) AS n').single()['n']
            assert before['review']==6238320 and before['movie']==48851 and before['product']==198404,before
            state['before']=before
            state['before_days']=session.run('MATCH(d:ReviewDay) RETURN d.day AS day,d.reviews AS reviews').data()
            state['before_years']=session.run('MATCH(y:ReviewYear) RETURN y.year AS year,y.reviews AS reviews').data()
            assert sum(r['reviews'] for r in state['before_days'])==6238310
            save()
        for label,key in graph.NODES.values():
            session.run(f'CREATE CONSTRAINT graph_c_{label.lower()} IF NOT EXISTS FOR(n:{label}) REQUIRE n.{key} IS UNIQUE').consume()
        session.run('CALL db.awaitIndexes(120)').consume()
        def run_file(tag,path,statement,key=None,allow_missing=False):
            digest=hashlib.sha256(path.read_bytes()).hexdigest()
            if tag in state['completed']:
                if state['completed'][tag]['sha256']!=digest:raise ValueError('Checkpoint input changed: '+tag)
                return
            result=graph.write(session,path,statement,1000,key)
            if result['missing_endpoints'] and not allow_missing:raise ValueError((tag,result))
            state['completed'][tag]=dict(sha256=digest,**result);save()
        for table,(label,key) in graph.NODES.items():
            if table in ('review','review_mapping','source_record'):
                run_file('node_'+table,DATA/f'{table}.parquet',graph.node_query(label,key),key)
            else:
                for operation in ('insert','update'):
                    path=DATA/operation/f'{table}.parquet'
                    extra='SET n.has_product_metadata=true' if table=='product' else ''
                    run_file('node_'+table+'_'+operation,path,graph.node_query(label,key,extra),key)
        for i,(table,statement) in enumerate(graph.EDGES):
            paths=[('activate',DATA/f'{table}.parquet')] if table in ('review','review_mapping') else [(op,DATA/op/f'{table}.parquet') for op in ('insert','update')]
            for operation,path in paths:
                run_file(f'edge_{i}_{table}_{operation}',path,statement,allow_missing=table=='merge_decision' and 'TARGETS' in statement)
        session.run('CREATE RANGE INDEX p4_decision_target IF NOT EXISTS FOR(d:Decision) ON(d.target_entity_id)').consume()
        session.run('CALL db.awaitIndexes(120)').consume()
        new_ids=pq.read_table(DATA/'insert/movie.parquet',columns=['movie_id']).column(0).to_pylist()
        session.run('UNWIND $ids AS id MATCH(m:Movie {movie_id:id}) MATCH(d:Decision {target_entity_id:id}) MERGE(d)-[:TARGETS]->(m)',ids=new_ids).consume()
        affected=pq.read_table(DATA/'movie.parquet',columns=['movie_id']).column(0).to_pylist()
        session.run('''UNWIND $ids AS id MATCH(m:Movie {movie_id:id}) UNWIND m.genre_list AS name
                     MERGE(g:Genre {name:name}) MERGE(m)-[:IN_GENRE]->(g)''',ids=affected).consume()
        classified=[]
        import csv
        with (DATA/'sidecars/classification.csv').open(encoding='utf-8-sig',newline='') as handle:
            classified=[{'asin':r['asin'],'decision':r['decision'],'reasons':r['reasons']} for r in csv.DictReader(handle)]
        for off in range(0,len(classified),1000):
            session.run('UNWIND $rows AS r MATCH(p:Product {product_id:r.asin}) SET p.classification=r.decision,p.classification_evidence=r.reasons',rows=classified[off:off+1000]).consume()
        done=set(state.get('stats_movies',[]))
        for off in range(0,len(affected),50):
            ids=[m for m in affected[off:off+50] if m not in done]
            if not ids:continue
            session.run(Query('''UNWIND $ids AS id MATCH(m:Movie {movie_id:id})
              CALL(m) {OPTIONAL MATCH(m)<-[:EDITION_OF]-(:Product)<-[:REVIEWS]-(r:Review)
                WITH DISTINCT r RETURN count(r) AS n,count(r.score) AS scored,avg(r.score) AS average,
                sum(r.score) AS total,count(CASE WHEN r.score>=4 THEN 1 END) AS high}
              SET m.n_reviews=n,m.q_review_count=n,m.q_score_count=scored,m.q_average_score=average,
                  m.q_score_sum=total,m.q_high_count=high,m.query_stats_version=1''',timeout=180),ids=ids).consume()
            done.update(ids);state['stats_movies']=sorted(done);save();print('movie statistics',len(done),flush=True)
        days=Counter({r['day']:r['reviews'] for r in state['before_days']})
        years=Counter({r['year']:r['reviews'] for r in state['before_years']})
        ntime=0
        for batch in pq.ParquetFile(DATA/'review.parquet').iter_batches(batch_size=20000,columns=['review_time']):
            for t in batch.column(0).to_pylist():
                if t is not None:
                    dt=datetime.fromtimestamp(t,timezone.utc);days[dt.date().isoformat()]+=1;years[dt.year]+=1;ntime+=1
        session.run('UNWIND $rows AS r MERGE(d:ReviewDay {day:r.day}) SET d.reviews=r.reviews',rows=[dict(day=k,reviews=v) for k,v in sorted(days.items())]).consume()
        session.run('UNWIND $rows AS r MERGE(y:ReviewYear {year:r.year}) SET y.reviews=r.reviews',rows=[dict(year=k,reviews=v) for k,v in sorted(years.items())]).consume()
        facts=json.loads(Path('/runtime/classification-facts.json').read_text())
        session.run('UNWIND $rows AS r MERGE(c:ClassificationCount {decision:r.decision}) SET c.pages=r.pages,c.source_sha256=$hash',
                    rows=[dict(decision=k,pages=v) for k,v in facts['counts'].items()],hash=facts['source_sha256']).consume()
        counts={}
        for table,(label,_) in graph.NODES.items():
            actual=session.run(f'MATCH(n:{label}) RETURN count(n) AS n').single()['n']
            additions=delta['tables'][table]['operations']['insert']
            if table in ('review','review_mapping'):additions=296114
            if table=='source_record':additions=305430
            expected=state['before'][table]+additions
            if actual!=expected:raise ValueError((table,actual,expected))
            counts[table]=actual
        timed=session.run(Query('MATCH(r:Review) RETURN count(r) AS n,count(r.review_time) AS timed',timeout=600)).single().data()
        assert timed['n']==6534434 and timed['timed']==6238310+ntime
        assert sum(days.values())==sum(years.values())==timed['timed']
        assert session.run('MATCH(d:ReviewDay) RETURN sum(d.reviews) AS n').single()['n']==timed['timed']
        # Verify native graph traversal against materialized statistics for old and new titles.
        samples=list(dict.fromkeys(new_ids[:3]+affected[:3]+['tt0241527','tt0034583']))
        comparisons=[]
        for movie in samples:
            row=session.run(Query('''MATCH(m:Movie {movie_id:$id}) OPTIONAL MATCH(m)<-[:EDITION_OF]-(:Product)<-[:REVIEWS]-(r:Review)
              WITH m,collect(DISTINCT r) AS reviews RETURN m.q_review_count AS stored,size(reviews) AS actual,
              m.q_score_count AS stored_scores,size([r IN reviews WHERE r.score IS NOT NULL]) AS actual_scores,
              m.q_score_sum AS stored_sum,reduce(n=0.0,r IN reviews|n+coalesce(r.score,0)) AS actual_sum''',timeout=120),id=movie).single().data()
            assert row['stored']==row['actual'] and row['stored_scores']==row['actual_scores'] and abs((row['stored_sum'] or 0)-row['actual_sum'])<1e-6,(movie,row)
            comparisons.append(dict(movie_id=movie,**row))
        verification=dict(status='passed',review_counts=timed,samples=comparisons,classification=facts,node_counts=counts)
        STATS.write_text(json.dumps(dict(status='complete',manifest_sha256=hashlib.sha256(MANIFEST.read_bytes()).hexdigest(),
            review_day_total=timed['timed'],review_day_count=len(days),years_done=True,verification=verification,delta_fingerprint=fingerprint),indent=2))
        state.update(status='complete',verification=verification);save()
        print('P4 graph load and statistics passed',counts,flush=True)


if __name__=='__main__':main()
