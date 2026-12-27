import hashlib,json
from pathlib import Path
from neo4j import Query
from load_graph import connect,database

def main():
    with connect() as d,d.session(database=database()) as s:
        facts=json.loads(Path('/runtime/classification-facts.json').read_text())
        s.run('UNWIND $rows AS r MERGE(c:ClassificationCount {decision:r.decision}) SET c.pages=r.pages,c.source_sha256=$hash',rows=[dict(decision=k,pages=v) for k,v in facts['counts'].items()],hash=facts['source_sha256']).consume()
        samples=s.run('MATCH(m:Movie) WHERE m.q_review_count>0 RETURN m.movie_id AS id ORDER BY m.movie_id LIMIT 5').value()
        samples+=['tt0241527','tt0034583']
        comparisons=[]
        for movie in samples:
            row=s.run(Query('''MATCH(m:Movie {movie_id:$id})
              OPTIONAL MATCH(m)<-[:EDITION_OF]-(:Product)<-[:REVIEWS]-(r:Review)
              WITH m,collect(DISTINCT r) AS reviews
              RETURN m.q_review_count AS stored,size(reviews) AS actual,
               m.q_score_count AS stored_scores,size([r IN reviews WHERE r.score IS NOT NULL]) AS actual_scores,
               m.q_score_sum AS stored_sum,reduce(n=0.0,r IN reviews|n+coalesce(r.score,0)) AS actual_sum''',timeout=120),id=movie).single().data()
            assert row['stored']==row['actual'] and row['stored_scores']==row['actual_scores'] and abs(row['stored_sum']-row['actual_sum'])<1e-6,(movie,row)
            comparisons.append(dict(movie_id=movie,**row))
        graph_years=s.run('MATCH(y:ReviewYear) RETURN sum(y.reviews) AS n').single()['n']
        actual=s.run('MATCH(r:Review) RETURN count(r) AS n,count(r.review_time) AS timed').single().data()
        assert graph_years==actual['timed'],(graph_years,actual)
        path=Path('/runtime/query-repair-graph.json');state=json.loads(path.read_text())
        state['manifest_sha256']=hashlib.sha256(Path('/dataset/full/warehouse/_manifest.json').read_bytes()).hexdigest()
        state['verification']={'status':'passed','review_year_total':graph_years,'review_counts':actual,'samples':comparisons,'classification':facts}
        path.write_text(json.dumps(state,indent=2))
        print(json.dumps(state['verification'],indent=2))

if __name__=='__main__':main()
