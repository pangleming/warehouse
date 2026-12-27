"""Native graph-derived sufficient statistics; resumable, no graph reload."""
import json
import hashlib
from pathlib import Path
from datetime import datetime
from neo4j import Query
from load_graph import connect,database

OUT=Path('/runtime/query-repair-graph.json')

def main():
    state=json.loads(OUT.read_text()) if OUT.exists() else {'completed_movies':0,'status':'building'}
    fingerprint=hashlib.sha256(Path('/dataset/full/warehouse/_manifest.json').read_bytes()).hexdigest()
    if state.get('manifest_sha256') not in (None,fingerprint):
        raise ValueError('Snapshot differs; use a separate statistics namespace')
    state['manifest_sha256']=fingerprint
    def save():
        state['updated_at']=datetime.now().astimezone().isoformat()
        OUT.write_text(json.dumps(state,indent=2))
    with connect() as driver,driver.session(database=database()) as s:
        movies=[r['id'] for r in s.run('MATCH (m:Movie) WHERE m.query_stats_version IS NULL RETURN m.movie_id AS id ORDER BY id')]
        for off in range(0,len(movies),100):
            s.run(Query('''UNWIND $ids AS id MATCH (m:Movie {movie_id:id})
              CALL (m) {
                OPTIONAL MATCH (m)<-[:EDITION_OF]-(:Product)<-[:REVIEWS]-(r:Review)
                WITH DISTINCT r RETURN count(r) AS n,count(r.score) AS scored,
                 avg(r.score) AS average,sum(r.score) AS total,
                 count(CASE WHEN r.score>=4 THEN 1 END) AS high
              }
              SET m.q_review_count=n,m.q_score_count=scored,m.q_average_score=average,
                  m.q_score_sum=total,m.q_high_count=high,m.query_stats_version=1''',timeout=180),ids=movies[off:off+100]).consume()
            state['completed_movies']+=len(movies[off:off+100]);save()
            print('movies',state['completed_movies'],flush=True)
        if not state.get('years_done'):
            years=s.run(Query('''MATCH (r:Review) WHERE r.review_time IS NOT NULL
                WITH date(datetime({epochSeconds:toInteger(r.review_time)})).year AS year,count(*) AS reviews
                MERGE (y:ReviewYear {year:year}) SET y.reviews=reviews RETURN year,reviews''',timeout=600)).data()
            state.update(years_done=True,years=years);save()
        state['status']='complete';save()

if __name__=='__main__': main()
