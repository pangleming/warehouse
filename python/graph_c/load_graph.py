"""Load the team's 13 Parquet tables into a dedicated Neo4j database."""
import argparse
import csv
import json
import math
import os
from pathlib import Path
import sys

import pyarrow.parquet as pq
from neo4j import GraphDatabase

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from warehouse.schema import TABLES

NODES = {
    'movie': ('Movie', 'movie_id'), 'product': ('Product', 'product_id'),
    'person': ('Person', 'person_id'), 'reviewer': ('Reviewer', 'reviewer_id'),
    'review': ('Review', 'review_id'), 'source_record': ('SourceRecord', 'source_record_id'),
    'field_assertion': ('Assertion', 'assertion_id'), 'field_selection': ('Selection', 'selection_id'),
    'merge_decision': ('Decision', 'decision_id'), 'review_mapping': ('ReviewOrigin', 'logical_review_id'),
    'person_alias': ('Alias', 'alias_id'),
}


def connect():
    return GraphDatabase.driver(os.getenv('NEO4J_URI', 'bolt://127.0.0.1:7687'),
                                auth=(os.getenv('NEO4J_USER', 'neo4j'), os.environ['NEO4J_PASSWORD']))


def database():
    return os.getenv('NEO4J_DATABASE', 'neo4j')


def node_query(label, key, extra=''):
    return f'UNWIND $rows AS r MERGE (n:{label} {{{key}:r.{key}}}) SET n += r {extra} RETURN count(n) AS n'


def edge_query(left, left_key, left_column, rel, right, right_key, right_column, merge='', props=''):
    return (f'UNWIND $rows AS r MATCH (a:{left} {{{left_key}:r.{left_column}}}) '
            f'MATCH (b:{right} {{{right_key}:r.{right_column}}}) '
            f'MERGE (a)-[e:{rel}{merge}]->(b) {props} RETURN count(e) AS n')


EDGES = [
    ('product_movie', edge_query('Product','product_id','product_id','EDITION_OF','Movie','movie_id','movie_id', props='SET e += r')),
    ('movie_person', edge_query('Person','person_id','person_id','CREDIT','Movie','movie_id','movie_id', ' {role:r.role}', 'SET e += r')),
    ('person_alias', edge_query('Person','person_id','person_id','HAS_ALIAS','Alias','alias_id','alias_id')),
    ('review', edge_query('Reviewer','reviewer_id','reviewer_id','WROTE','Review','review_id','review_id')),
    ('review', edge_query('Review','review_id','review_id','REVIEWS','Product','product_id','product_id')),
    ('review_mapping', edge_query('Review','review_id','logical_review_id','HAS_ORIGIN','ReviewOrigin','logical_review_id','logical_review_id')),
    ('product', edge_query('Product','product_id','product_id','FROM_SOURCE','SourceRecord','source_record_id','source_record_id')),
    ('field_assertion', edge_query('Movie','movie_id','entity_id','HAS_ASSERTION','Assertion','assertion_id','assertion_id')),
    ('field_assertion', edge_query('Assertion','assertion_id','assertion_id','FROM_SOURCE','SourceRecord','source_record_id','source_record_id')),
    ('field_selection', edge_query('Movie','movie_id','entity_id','HAS_SELECTION','Selection','selection_id','selection_id')),
    ('field_selection', edge_query('Selection','selection_id','selection_id','CHOOSES','Assertion','assertion_id','chosen_assertion_id')),
    ('merge_decision', edge_query('Product','product_id','source_entity_id','HAS_DECISION','Decision','decision_id','decision_id')),
    ('merge_decision', edge_query('Decision','decision_id','decision_id','TARGETS','Movie','movie_id','target_entity_id')),
]


# 只收"评论所属商品有页面"的记录，与 A 端口径保持一致；为 None 表示不过滤（旧口径）
KEEP_PRODUCTS: set[str] | None = None


def keep_row(stem, row):
    """review / review_mapping 按 product_id 过滤，source_record 按 entity_hint 判断。"""
    if KEEP_PRODUCTS is None:
        return True
    if stem in ('review', 'review_mapping'):
        return row['product_id'] in KEEP_PRODUCTS
    if stem != 'source_record' or row['source_type'] != 'amazon_review':
        return True
    return row['entity_hint'] in KEEP_PRODUCTS


def batches(path, size):
    for batch in pq.ParquetFile(path).iter_batches(batch_size=size):
        rows = batch.to_pylist()
        for row in rows:
            for key, value in row.items():
                if isinstance(value, float) and not math.isfinite(value):
                    row[key] = None
            if path.stem == 'person_alias':
                row['alias_id'] = json.dumps([row['person_id'], row['alias_norm']], ensure_ascii=False)
            if path.stem == 'movie':
                row['genre_list'] = sorted({s.strip() for s in (row['genres'] or '').split(',') if s.strip()})
        rows = [row for row in rows if keep_row(path.stem, row)]
        if rows:
            yield rows


def write(session, path, statement, size, key=None):
    given = written = 0
    print(f'BEGIN {path.stem} key={key or "relationship"}', flush=True)
    next_progress = 50000
    for rows in batches(path, size):
        if key and any(not row.get(key) for row in rows):
            raise ValueError(f'{path.name} has a missing key in {key}')
        given += len(rows)
        written += session.execute_write(lambda tx: tx.run(statement, rows=rows).single(strict=True)['n'])
        if given >= next_progress:
            print(f'PROGRESS {path.stem} input={given:,} matched={written:,}', flush=True)
            next_progress = given + 50000
    print(f'END {path.stem} input={given:,} matched={written:,}', flush=True)
    return {'input': given, 'matched': written, 'missing_endpoints': given - written}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--warehouse', type=Path, default=Path(os.getenv('WAREHOUSE_DIR', 'data/full/warehouse')))
    cli.add_argument('--batch-size', type=int, default=2000)
    cli.add_argument('--report', type=Path)
    cli.add_argument('--classification', type=Path, help='Optional pipeline out/classification.csv')
    cli.add_argument('--require-product', action='store_true',
                     help='只装载评论所属商品有页面的记录（与 A 端口径一致）')
    args = cli.parse_args()
    if args.batch_size < 1:
        cli.error('--batch-size must be positive')
    if args.require_product:
        global KEEP_PRODUCTS
        products = pq.ParquetFile(args.warehouse / 'product.parquet').read(columns=['product_id'])
        KEEP_PRODUCTS = set(products.column('product_id').to_pylist())
        print(f'过滤启用：只装载属于 {len(KEEP_PRODUCTS):,} 个商品页的评论', flush=True)
    for table, (_, columns) in TABLES.items():
        schema = pq.ParquetFile(args.warehouse / f'{table}.parquet').schema_arrow.names
        if missing := set(columns) - set(schema):
            raise ValueError(f'{table}: missing Parquet columns {sorted(missing)}')
    report = {'warehouse': args.warehouse.name, 'nodes': {}, 'edges': {}}
    with connect() as driver, driver.session(database=database()) as session:
        for label, key in NODES.values():
            session.run(f'CREATE CONSTRAINT graph_c_{label.lower()} IF NOT EXISTS FOR (n:{label}) REQUIRE n.{key} IS UNIQUE').consume()
        session.run('CALL db.awaitIndexes(120)').consume()
        for table, (label, key) in NODES.items():
            extra = 'SET n.has_product_metadata = true' if table == 'product' else ''
            report['nodes'][table] = write(session, args.warehouse / f'{table}.parquet', node_query(label, key, extra), args.batch_size, key)
        # The team schema explicitly allows a review whose ASIN has no product page.
        placeholders = ('UNWIND $rows AS r WITH r WHERE r.product_id IS NOT NULL AND r.product_id <> "" '
                        'MERGE (p:Product {product_id:r.product_id}) ON CREATE SET p.has_product_metadata=false RETURN count(p) AS n')
        write(session, args.warehouse/'review.parquet', placeholders, args.batch_size)
        session.run('CREATE RANGE INDEX graph_c_movie_year IF NOT EXISTS FOR (m:Movie) ON (m.start_year)').consume()
        session.run('CREATE RANGE INDEX graph_c_movie_title IF NOT EXISTS FOR (m:Movie) ON (m.primary_title)').consume()
        session.run('CREATE RANGE INDEX graph_c_person_name IF NOT EXISTS FOR (p:Person) ON (p.canonical_name)').consume()
        for index, (table, statement) in enumerate(EDGES, 1):
            report['edges'][f'{index:02d}_{table}'] = write(session, args.warehouse/f'{table}.parquet', statement, args.batch_size)
        if args.classification:
            with args.classification.open(encoding='utf-8-sig', newline='') as source:
                classifications = [{'asin': row['asin'], 'decision': row['decision'],
                                    'reasons': row['reasons']} for row in csv.DictReader(source)]
            for offset in range(0, len(classifications), args.batch_size):
                session.run('UNWIND $rows AS r MATCH (p:Product {product_id:r.asin}) '
                            'SET p.classification=r.decision, p.classification_evidence=r.reasons',
                            rows=classifications[offset:offset+args.batch_size]).consume()
            report['classification_counts'] = session.run('MATCH (p:Product) WHERE p.classification IS NOT NULL '
                                                           'RETURN p.classification AS decision, count(p) AS count').data()
        genres = ('MATCH (m:Movie) UNWIND m.genre_list AS name MERGE (g:Genre {name:name}) '
                  'MERGE (m)-[:IN_GENRE]->(g)')
        session.run('CREATE CONSTRAINT graph_c_genre IF NOT EXISTS FOR (g:Genre) REQUIRE g.name IS UNIQUE').consume()
        session.run(genres).consume()
        session.run('CALL db.awaitIndexes(120)').consume()
        # 把每部电影的评论数物化到节点上：评论量到百万级后，查询里再展开 REVIEWS 边聚合会撑爆内存
        session.run('MATCH (m:Movie)<-[:EDITION_OF]-(:Product)<-[:REVIEWS]-(r:Review) '
                    'WITH m, count(r) AS n SET m.n_reviews = n').consume()
        session.run('MATCH (m:Movie) WHERE m.n_reviews IS NULL SET m.n_reviews = 0').consume()
        report['placeholder_products'] = session.run('MATCH (p:Product {has_product_metadata:false}) RETURN count(p) AS n').single()['n']
        report['graph_nodes'] = session.run('MATCH (n) RETURN count(n) AS n').single()['n']
        report['graph_relationships'] = session.run('MATCH ()-[r]->() RETURN count(r) AS n').single()['n']
        report['neo4j_version'] = session.run('CALL dbms.components() YIELD versions, name WHERE name = "Neo4j Kernel" RETURN versions[0] AS version').single()['version']
    output = json.dumps(report, ensure_ascii=False, indent=2)
    if args.report:
        args.report.write_text(output + '\n', encoding='utf-8')
    print(output)


if __name__ == '__main__':
    main()
