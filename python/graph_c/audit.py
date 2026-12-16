"""Reconcile graph counts with the supplied snapshot."""
import json
from pathlib import Path
import pyarrow.parquet as pq
from load_graph import NODES, connect, database

root = Path("data/full/warehouse")
tables = {p.stem: pq.ParquetFile(p).metadata.num_rows for p in root.glob("*.parquet")}
checks = {
    "reviewed_movies": "MATCH (r:Review)-[:REVIEWS]->(:Product)-[:EDITION_OF]->(m:Movie) RETURN count(DISTINCT r) AS reviews, count(DISTINCT m) AS movies",
    "origins": "MATCH (s:SourceRecord) RETURN s.source_type AS type, count(*) AS records ORDER BY type",
    "decisions": "MATCH (d:Decision) RETURN d.decision AS status,count(*) AS total,count(CASE WHEN EXISTS {(d)-[:TARGETS]->()} THEN 1 END) AS linked ORDER BY status",
    "constraints": "SHOW CONSTRAINTS YIELD name RETURN name ORDER BY name",
    "indexes": "SHOW INDEXES YIELD name,state RETURN name,state ORDER BY name",
    "series": "MATCH (m:Movie) WHERE m.primary_title STARTS WITH 'Harry Potter' OPTIONAL MATCH (p:Product)-[:EDITION_OF]->(m) OPTIONAL MATCH (p)-[:FROM_SOURCE]->(s:SourceRecord) RETURN m.movie_id AS id,m.primary_title AS title,count(DISTINCT p) AS products,count(DISTINCT s) AS pages ORDER BY title",
}
with connect() as driver, driver.session(database=database()) as session:
    results = {name:session.run(q).data() for name,q in checks.items()}
    counts = {}
    for table,(label,key) in NODES.items():
        condition = " WHERE n.has_product_metadata" if table == "product" else ""
        counts[table] = session.run(f"MATCH (n:{label}){condition} RETURN count(n)").single()[0]
    edges = session.run("MATCH ()-[e]->() RETURN type(e) AS rel,count(*) AS total").data()
    actual = {r['rel']:r['total'] for r in edges}
    counts.update(movie_person=actual['CREDIT'], product_movie=actual['EDITION_OF'])
    results.update(input_rows=tables, graph_counts=counts, relationships=actual)
    if counts != tables or any(i["state"] != "ONLINE" for i in results["indexes"]):
        raise ValueError((counts,tables,results["indexes"]))
    for rel,table in [('WROTE','review'),('REVIEWS','review'),('HAS_ORIGIN','review_mapping'),('HAS_ALIAS','person_alias'),('HAS_SELECTION','field_selection'),('HAS_ASSERTION','field_assertion')]:
        if actual[rel] != tables[table]:
            raise ValueError(rel)
print(json.dumps(results,ensure_ascii=False,indent=2))
