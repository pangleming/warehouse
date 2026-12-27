"""Read the provided Parquet package without modifying it; export auditable COPY files.

Run with `python -s -m warehouse.prepare_package` using the existing Anaconda pyarrow.
"""
import collections
import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path

from .common import ROOT, WORKSPACE, sha256, write_json
from .load import copy_csv

KEYS = {'movie':['movie_id'],'product':['product_id'],'person':['person_id'],
        'reviewer':['reviewer_id'],'review':['review_id'],
        'product_movie':['product_id','movie_id'],'movie_person':['movie_id','person_id','role'],
        'person_alias':['person_id','alias','alias_type','source'],
        'review_mapping':['raw_review_id'],'source_record':['source_record_id'],
        'field_assertion':['assertion_id'],'field_selection':['selection_id'],
        'merge_decision':['decision_id']}


# 这三张表随评论数线性增长：全量 788 万条评论时整表读进内存会 OOM，
# 因此流式写出 CSV，只保留后续校验需要的聚合量（计数、和、键集合）。
STREAMED = ('review', 'review_mapping', 'source_record')


def keep_row(name, row, products):
    """A 端只收"评论所属商品有页面"的记录；源记录按 entity_hint 判断同一口径。"""
    if name in ('review', 'review_mapping'):
        return row['product_id'] in products
    if row['source_type'] != 'amazon_review':
        return True
    return row['entity_hint'] in products


def accumulate(name, row, stats, products, reviewers):
    """累计流式表的校验指标，替代原来对整表 records 的遍历。"""
    if name == 'review_mapping':
        stats['mapping_keys'].add(row['raw_review_id'])
    elif name == 'source_record':
        stats['source_ids'].add(row['source_record_id'])
    else:
        stats['review_keys'].add(row['review_id'])
        slot = stats['by_product'][row['product_id']]
        slot[0] += 1
        if row['score'] is not None and 1 <= row['score'] <= 5:
            slot[1] += 1
            slot[2] += row['score']
        if row['score'] is not None:
            stats['score_sum'] += row['score']
        if row['product_id'] not in products:
            stats['unknown_products'].add(row['product_id'])
        if row['reviewer_id'] not in reviewers:
            stats['orphan_reviewers'] += 1


def resolve_package(package=None):
    if package is None:
        candidates = [WORKSPACE / 'data/full/warehouse', WORKSPACE / 'warehouse']
    else:
        candidates = [Path(package)]

    for candidate in candidates:
        for directory in (candidate, candidate / 'warehouse'):
            if (directory / '_manifest.json').is_file():
                return directory.resolve()

    searched = ', '.join(str(candidate) for candidate in candidates)
    raise FileNotFoundError(f'Parquet package manifest not found in: {searched}')


def prepare(package=None):
    import pyarrow as pa
    import pyarrow.parquet as pq
    package = resolve_package(package)
    manifest_path = package/'_manifest.json'
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    target = ROOT/'runtime/package'
    target.mkdir(parents=True,exist_ok=True)
    specs, data = {}, {}
    stats = dict(review_keys=set(), mapping_keys=set(), source_ids=set(),
                 by_product=collections.defaultdict(lambda: [0, 0, 0.0]),
                 score_sum=0.0, unknown_products=set(), orphan_reviewers=0)
    products, reviewers = set(), set()
    for name in KEYS:
        path = package/f'{name}.parquet'
        parquet = pq.ParquetFile(path)
        declared = manifest['tables'][name]
        if parquet.metadata.num_rows != declared['rows'] or parquet.schema_arrow.names != declared['columns']:
            raise ValueError(f'Manifest mismatch: {name}')
        schema = []
        for field in parquet.schema_arrow:
            if not re.fullmatch('[a-z_]+',field.name):
                raise ValueError('Unexpected identifier')
            dtype = field.type
            sql_type = ('TEXT' if pa.types.is_string(dtype) or pa.types.is_large_string(dtype) else
                        'BIGINT' if pa.types.is_integer(dtype) else
                        'DOUBLE PRECISION' if pa.types.is_floating(dtype) else
                        'BOOLEAN' if pa.types.is_boolean(dtype) else None)
            if not sql_type:
                raise ValueError(f'Unsupported source type: {field}')
            schema.append([field.name,sql_type])
        streamed = name in STREAMED
        records = [] if not streamed else None
        rows_written = 0
        csv_path = target/f'{name}.csv'
        with csv_path.open('w',encoding='utf-8',newline='') as output:
            for batch in parquet.iter_batches(batch_size=5000):
                batch_rows = batch.to_pylist()
                for row in batch_rows:
                    for key,value in row.items():
                        if isinstance(value,float) and not math.isfinite(value):
                            row[key] = None
                        elif isinstance(value,bool):
                            row[key] = 'true' if value else 'false'
                if streamed:
                    batch_rows = [r for r in batch_rows if keep_row(name, r, products)]
                    if not batch_rows:
                        continue
                    for row in batch_rows:
                        accumulate(name, row, stats, products, reviewers)
                output.write(copy_csv(batch_rows,parquet.schema_arrow.names).read())
                rows_written += len(batch_rows)
                if not streamed:
                    records.extend(batch_rows)
        if streamed:
            seen = {'review': stats['review_keys'], 'review_mapping': stats['mapping_keys'],
                    'source_record': stats['source_ids']}[name]
            duplicates = rows_written - len(seen)
        else:
            duplicates = rows_written - len({tuple(r[k] for k in KEYS[name]) for r in records})
        if duplicates:
            raise ValueError(f'Duplicate source keys: {name}: {duplicates}')
        specs[name] = dict(rows=rows_written,columns=schema,keys=KEYS[name],
                           source_sha256=sha256(path),csv_sha256=sha256(csv_path))
        if not streamed:
            data[name] = records
            if name == 'product':
                products.update(r['product_id'] for r in records)
            elif name == 'reviewer':
                reviewers.update(r['reviewer_id'] for r in records)
        print(f'Prepared {name}: {rows_written:,} rows',flush=True)
    ids = {name:{r[name+'_id'] for r in data[name]} for name in ('movie','person','product','reviewer')}
    orphans = {}
    for table,refs in {'product_movie':[('product_id','product'),('movie_id','movie')],
                       'movie_person':[('movie_id','movie'),('person_id','person')]}.items():
        for column,parent in refs:
            orphans[table+'.'+column] = sum(r[column] not in ids[parent] for r in data[table])
    orphans['review.product_id'] = len(stats['unknown_products'])
    orphans['review.reviewer_id'] = stats['orphan_reviewers']
    if any(n for k,n in orphans.items() if k != 'review.product_id'):
        raise ValueError(f'Unexpected broken core references: {orphans}')
    source_ids = stats['source_ids']
    assertion_ids = {r['assertion_id'] for r in data['field_assertion']}
    link_counts = collections.Counter(r['product_id'] for r in data['product_movie'])
    allowed = {r['movie_id'] for r in data['movie'] if r['title_type']=='movie'}
    single = {r['product_id']:r['movie_id'] for r in data['product_movie']
              if link_counts[r['product_id']]==1 and r['supports_bundle']=='false' and r['movie_id'] in allowed}
    ratings = {mid:[0,0,0.0] for mid in allowed}
    for product_id, slot in stats['by_product'].items():
        mid = single.get(product_id)
        if mid:
            ratings[mid][0] += slot[0]
            ratings[mid][1] += slot[1]
            ratings[mid][2] += slot[2]
    # Check top reviewed movies and zero-review films against independently computed references.
    top = sorted(allowed,key=lambda m:(-ratings[m][0],m))[:5]
    zero = next((mid for mid in sorted(allowed) if ratings[mid][0]==0),None)
    selected = top+([zero] if zero else [])
    references = [dict(movie_id=m,logical_review_count=ratings[m][0],score_count=ratings[m][1],
                       score_sum=ratings[m][2],version_count=sum(r['movie_id']==m for r in data['product_movie']))
                  for m in selected]
    metadata = dict(dataset_version=manifest['dataset_version'],scope='all_rows_in_provided_package',
        generated_at=manifest['generated_at'],source_params=manifest['params'],
        review_coverage='Full SNAP corpus parsed; only reviews whose product page exists are loaded.',
        movie_policy="title_type='movie'; tvMovie and video retained but excluded from default film analysis",
        rating_policy='One source logical review; unique non-bundle product mapping to eligible movie only.',
        title_type_counts=dict(collections.Counter(r['title_type'] for r in data['movie'])),
        orphan_counts=orphans,
        unresolved_product_source_records=sum(r['source_record_id'] not in source_ids for r in data['product']),
        unresolved_assertion_sources=sum(r['source_record_id'] not in source_ids for r in data['field_assertion']),
        unresolved_chosen_assertions=sum(r['chosen_assertion_id'] not in assertion_ids for r in data['field_selection']),
        review_score_sum=stats['score_sum'],
        eligible_movie_review_count=sum(v[0] for v in ratings.values()),
        eligible_movie_score_count=sum(v[1] for v in ratings.values()),
        eligible_movie_score_sum=sum(v[2] for v in ratings.values()),
        unregistered_review_product_ids=len(stats['unknown_products']))
    fingerprint = sha256(manifest_path)+''.join(v['source_sha256'] for v in specs.values())
    import hashlib
    lock = dict(fingerprint=hashlib.sha256(fingerprint.encode()).hexdigest(),metadata=metadata,
                tables=specs,references=references,pyarrow_version=pa.__version__)
    write_json(ROOT/'output/package-lock.json',lock)
    print(json.dumps(metadata,ensure_ascii=True,indent=2))


if __name__ == '__main__':
    prepare()
