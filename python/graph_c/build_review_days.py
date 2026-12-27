import json
from pathlib import Path
from neo4j import Query
from load_graph import connect,database
with connect() as d,d.session(database=database()) as s:
    s.run('CREATE CONSTRAINT repair_day_key IF NOT EXISTS FOR (d:ReviewDay) REQUIRE d.day IS UNIQUE').consume()
    rows=s.run(Query('''MATCH(r:Review) WHERE r.review_time IS NOT NULL
      WITH toString(date(datetime({epochSeconds:toInteger(r.review_time)}))) AS day,count(*) AS reviews
      MERGE(d:ReviewDay {day:day}) SET d.reviews=reviews RETURN day,reviews''',timeout=600)).data()
    assert sum(r['reviews'] for r in rows)==s.run('MATCH(r:Review) RETURN count(r.review_time) AS n').single()['n']
    p=Path('/runtime/query-repair-graph.json');state=json.loads(p.read_text())
    state['review_day_count']=len(rows);state['review_day_total']=sum(r['reviews'] for r in rows)
    p.write_text(json.dumps(state,indent=2));print('PASS',len(rows),state['review_day_total'])
