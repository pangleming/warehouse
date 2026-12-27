"""Independently reconcile the finished graph with the filtered shared package."""
from datetime import datetime
import hashlib
import json
from pathlib import Path
import pyarrow.parquet as pq
from load_graph import NODES, EDGES, connect, database


def main():
    package = Path('/dataset/full/warehouse')
    lock = json.loads(Path('/app/python/relational/output/package-lock.json').read_text())
    manifest = package / '_manifest.json'
    imported = json.loads(Path('/runtime/graph_import.json').read_text())
    expected = {name: spec['rows'] for name, spec in lock['tables'].items()}
    aliases = pq.read_table(package/'person_alias.parquet', columns=['person_id','alias_norm']).to_pylist()
    alias_count = len({(row['person_id'],row['alias_norm']) for row in aliases})
    del aliases
    movies = set(pq.read_table(package/'movie.parquet',columns=['movie_id']).column(0).to_pylist())
    movie_assertions = sum(row['entity_id'] in movies for row in pq.read_table(package/'field_assertion.parquet',columns=['entity_id']).to_pylist())
    movie_selections = sum(row['entity_id'] in movies for row in pq.read_table(package/'field_selection.parquet',columns=['entity_id']).to_pylist())
    mapped_decisions = sum(row['target_entity_id'] in movies for row in pq.read_table(package/'merge_decision.parquet',columns=['target_entity_id']).to_pylist())
    matches = [expected['product_movie'],expected['movie_person'],expected['person_alias'],
        expected['review'],expected['review'],expected['review_mapping'],expected['product'],
        movie_assertions,expected['field_assertion'],movie_selections,expected['field_selection'],
        expected['merge_decision'],mapped_decisions]
    errors = []
    actual_nodes = {}
    actual_edges = {}
    for index, ((table,_), matched) in enumerate(zip(EDGES,matches),1):
        key=f'{index:02d}_{table}'
        spec=imported['edges'][key]
        if spec['input'] != expected[table] or spec['matched'] != matched:
            errors.append(f'Import endpoint reconciliation failed: {key}')
    with connect() as driver, driver.session(database=database()) as session:
        for table,(label,_) in NODES.items():
            required=alias_count if table=='person_alias' else expected[table]
            actual=session.run(f'MATCH (n:{label}) RETURN count(n) AS n').single()['n']
            actual_nodes[label]=actual
            if actual != required:
                errors.append(f'Node count mismatch: {label}, {actual}!={required}')
        edge_counts = dict(EDITION_OF=expected['product_movie'],CREDIT=expected['movie_person'],
            HAS_ALIAS=alias_count,WROTE=expected['review'],REVIEWS=expected['review'],
            HAS_ORIGIN=expected['review_mapping'],FROM_SOURCE=expected['product']+expected['field_assertion'],
            HAS_ASSERTION=movie_assertions,HAS_SELECTION=movie_selections,CHOOSES=expected['field_selection'],
            HAS_DECISION=expected['merge_decision'],TARGETS=mapped_decisions)
        for kind,required in edge_counts.items():
            actual=session.run(f'MATCH ()-[r:{kind}]->() RETURN count(r) AS n').single()['n']
            actual_edges[kind]=actual
            if actual != required:
                errors.append(f'Relationship count mismatch: {kind}, {actual}!={required}')
    report=dict(status='failed' if errors else 'passed',checked_at=datetime.now().astimezone().isoformat(),
        dataset_version='baseline-20261226',manifest_sha256=hashlib.sha256(manifest.read_bytes()).hexdigest(),
        fingerprint=lock['fingerprint'],node_counts=actual_nodes,relationship_counts=actual_edges,
        unmapped_decisions_without_movie_target=expected['merge_decision']-mapped_decisions,
        alias_policy='Unique(person_id,alias_norm), as declared by the graph model.',errors=errors)
    Path('/runtime/graph-verification.json').write_text(json.dumps(report,indent=2))
    print(json.dumps(report,indent=2))
    if errors: raise SystemExit(1)


if __name__=='__main__': main()
