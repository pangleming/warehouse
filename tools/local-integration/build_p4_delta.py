"""Build and validate an isolated, base-bound P4 Parquet delta; never load a DB."""
from pathlib import Path
from collections import Counter, defaultdict
import csv
import gc
import hashlib
import importlib.util
import json
import os
import re
import shutil
import sys
import traceback

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from prepare_p4_metadata import ROOT, BASE, DEST, OUT, SUP, CODE, digest, now, save, checked_copy
from p4_delta_rules import KEYS, key, same, merge_movie, person_counts, reconcile_assertions
from task_lock import exclusive

PUBLIC=BASE/'data/full/warehouse'
WORK=DEST/'warehouse-delta'
STAGING=WORK/'staging'
PACKAGE=WORK/'package'
FINGERPRINT=None


def status(stage, **extra):
    print(f'{now()} {stage} {extra}',flush=True)
    save(DEST/'warehouse-status.json',{'status':'running','stage':stage,'updated_at':now(),
         'pid':os.getpid(),'input_fingerprint':FINGERPRINT,'database_loaded':False,**extra})


def records(path, columns=None):
    return pq.read_table(path,columns=columns).to_pylist()


def write(path, rows, schema):
    path.parent.mkdir(parents=True,exist_ok=True)
    temp=path.with_suffix('.parquet.partial')
    table=pa.Table.from_pylist(rows,schema=schema)
    pq.write_table(table,temp,compression='snappy')
    temp.replace(path)
    return len(rows)


def select_public(name, column, values, target):
    schema=pq.read_schema(PUBLIC/f'{name}.parquet')
    lookup=pa.array(sorted(values),type=schema.field(column).type)
    total=0
    temp=target.with_suffix('.parquet.partial')
    with pq.ParquetWriter(temp,schema,compression='snappy') as writer:
        for batch in pq.ParquetFile(PUBLIC/f'{name}.parquet').iter_batches(batch_size=5000):
            selected=batch.filter(pc.is_in(batch.column(batch.schema.get_field_index(column)),value_set=lookup))
            if selected.num_rows:
                writer.write_batch(selected)
                total+=selected.num_rows
    temp.replace(target)
    status('extract_public',table=name,rows=total)
    return total


def source_guard():
    return {p.name:{'size':p.stat().st_size,'mtime_ns':p.stat().st_mtime_ns,'sha256':digest(p)}
            for p in sorted(PUBLIC.glob('*.parquet'))}


def preflight():
    global FINGERPRINT
    WORK.mkdir(exist_ok=True)
    STAGING.mkdir(exist_ok=True)
    PACKAGE.mkdir(exist_ok=True)
    meta=json.loads((DEST/'metadata-manifest.json').read_text(encoding='utf-8'))
    if meta['status']!='metadata_ready_not_loaded' or meta['validation']['status']!='passed':
        raise ValueError('P4 metadata is not ready')
    for name, item in meta['outputs'].items():
        if digest(OUT/name)!=item['sha256']:
            raise ValueError(f'Metadata changed: {name}')
    if digest(PUBLIC/'_manifest.json')!=meta['base_manifest_sha256']:
        raise ValueError('Baseline manifest changed')
    inputs={'metadata_manifest_sha256':digest(DEST/'metadata-manifest.json'),
            'base_manifest_sha256':meta['base_manifest_sha256'],
            'builder_sha256':digest(Path(__file__)),
            'rules_sha256':digest(Path(__file__).with_name('p4_delta_rules.py')),
            'html_sources_sha256':digest(SUP/'html-sources.jsonl'),
            'crawler_sources':{p.name:digest(p) for p in sorted((SUP/'crawler-results').glob('*.jsonl'))}}
    FINGERPRINT=hashlib.sha256(json.dumps(inputs,sort_keys=True).encode()).hexdigest()
    old=WORK/'inputs.json'
    if old.exists() and json.loads(old.read_text(encoding='utf-8'))['fingerprint']!=FINGERPRINT:
        raise ValueError('Delta inputs or implementation changed; use a different package version')
    status('fingerprint_baseline')
    guards=source_guard()
    save(old,{'fingerprint':FINGERPRINT,'created_at':now(),'inputs':inputs,'baseline_files':guards})
    return guards


def build_staging():
    marker=WORK/'staging-complete.json'
    if marker.exists():
        previous=json.loads(marker.read_text(encoding='utf-8'))
        if previous['fingerprint']!=FINGERPRINT or not all(digest(STAGING/name)==sha for name,sha in previous['outputs'].items()):
            raise ValueError('Staging checkpoint does not match inputs or output hashes')
        status('reuse_verified_staging')
        return
    for source in (BASE/'code/python/warehouse').glob('*.py'):
        checked_copy(source,CODE/'warehouse'/source.name)
    os.environ.update(DATA_DIR=str(BASE/'data'),OUT_DIR=str(OUT),WAREHOUSE_DIR=str(STAGING),RAW_HTML_DIR=str(SUP/'raw_html'))
    sys.path.insert(0,str(CODE))
    spec=importlib.util.spec_from_file_location('p4_warehouse_builder',CODE/'warehouse/build_warehouse.py')
    builder=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(builder)
    pages=builder.read_jsonl(builder.PAGES)
    asins={r['asin'] for r in pages}
    loaded_products=set(pq.read_table(PUBLIC/'product.parquet',columns=['product_id']).column(0).to_pylist())
    if len(pages)!=len(asins) or asins & loaded_products:
        raise ValueError('New ASIN uniqueness/disjointness failed')
    builder.ROOT=str(ROOT)
    crawl={}
    for file in sorted((SUP/'crawler-results').glob('*.jsonl')):
        for line in file.open(encoding='utf-8-sig'):
            row=json.loads(line)
            if row.get('success') is True and row.get('asin') in asins and row.get('scraped_at'):
                crawl[row['asin']]=row['scraped_at']
    html={}
    for line in (SUP/'html-sources.jsonl').open(encoding='utf-8'):
        row=json.loads(line);asin=Path(row['path']).name.removesuffix('.html.gz')
        if asin in asins:
            html[asin]=row
    if set(html)!=asins:
        raise ValueError('Missing archived HTML for a valid page')
    def sources(*_):
        rows=[];links={}
        for batch in pq.ParquetFile(PUBLIC/'source_record.parquet').iter_batches(batch_size=30000):
            mask=pc.is_in(batch.column(batch.schema.get_field_index('source_type')),value_set=pa.array(['imdb_tsv','amazon_review_file']))
            rows.extend(batch.filter(mask).to_pylist())
        if len(rows)!=5:
            raise ValueError('Expected four IMDb files and one original review file')
        for asin,item in sorted(html.items()):
            path=Path(item['path']);sha1=hashlib.sha1();sha256=hashlib.sha256()
            with path.open('rb') as handle:
                for block in iter(lambda:handle.read(1024*1024),b''):
                    sha1.update(block);sha256.update(block)
            if sha256.hexdigest()!=item['sha256']:
                raise ValueError(f'Frozen HTML changed: {asin}')
            uri=path.relative_to(ROOT).as_posix()
            identity=builder.sid('sr',f'amazon_html|{uri}')
            links[asin]=identity
            rows.append({'source_record_id':identity,'source_type':'amazon_html','source_uri':uri,
                         'snapshot_hash':sha1.hexdigest(),'raw_locator':f'asin:{asin}',
                         'fetched_at':crawl.get(asin,''),'entity_hint':asin})
        status('html_lineage_ready',rows=len(html))
        return rows,links
    builder.build_html_index=lambda:{}
    builder.load_crawl_times=lambda:crawl
    builder.build_source_records=sources
    original_writer=builder.TableWriter
    class SmallWriter(original_writer):
        def __init__(self,name,out_dir,chunk_rows=20000):
            super().__init__(name,out_dir,chunk_rows)
    builder.TableWriter=SmallWriter
    class Extracted:
        def __init__(self,name,count):self.name=name;self.count=count
        def finish(self):return {'rows':self.count,'path':str(STAGING/f'{self.name}.parquet')}
    def reviews(_max_lines,source_writer,_out_dir):
        count=select_public('review','product_id',asins,STAGING/'review.parquet')
        mapping_count=select_public('review_mapping','product_id',asins,STAGING/'review_mapping.parquet')
        people=set(pq.read_table(STAGING/'review.parquet',columns=['reviewer_id']).column(0).to_pylist())
        select_public('reviewer','reviewer_id',people,STAGING/'reviewer.parquet')
        selected_reviewers=records(STAGING/'reviewer.parquet')
        lookup=pa.array(sorted(asins))
        nsource=0
        for batch in pq.ParquetFile(PUBLIC/'source_record.parquet').iter_batches(batch_size=20000):
            mask=pc.and_(pc.is_in(batch.column(batch.schema.get_field_index('entity_hint')),value_set=lookup),
                         pc.equal(batch.column(batch.schema.get_field_index('source_type')),'amazon_review'))
            for row in batch.filter(mask).to_pylist():
                source_writer.append(row);nsource+=1
        if (count,mapping_count,nsource)!=(296114,296114,296114):
            raise ValueError(f'Unexpected review lineage coverage: {count}/{mapping_count}/{nsource}')
        status('review_lineage_ready',reviews=count,reviewers=len(people),sources=nsource)
        return selected_reviewers,Extracted('review',count),Extracted('review_mapping',mapping_count)
    builder.build_reviews=reviews
    previous=sys.argv
    try:
        sys.argv=[str(CODE/'warehouse/build_warehouse.py'),'--out-dir',str(STAGING)]
        builder.main()
    finally:sys.argv=previous
    save(marker,{'fingerprint':FINGERPRINT,'finished_at':now(),'outputs':{p.name:digest(p) for p in STAGING.glob('*.parquet')}})


def load_old(name, wanted=None):
    found={}
    for batch in pq.ParquetFile(PUBLIC/f'{name}.parquet').iter_batches(batch_size=30000):
        for row in batch.to_pylist():
            k=key(name,row)
            if wanted is None or k in wanted:
                if k in found:raise ValueError(f'Baseline duplicate key: {name}/{k}')
                found[k]=row
    return found


def reconcile():
    status('reconcile_metadata')
    candidates={name:records(STAGING/f'{name}.parquet') for name in KEYS if name not in ('review','review_mapping','source_record')}
    people=candidates['person'];person_ids={r['person_id'] for r in people}
    # Global name uniqueness is checked against all baseline people plus new people.
    old_people=load_old('person')
    merged_people={r['person_id']:r for r in old_people.values()}
    merged_people.update({r['person_id']:r for r in people if r['person_id'] not in merged_people})
    sys.path.insert(0,str(CODE))
    from asin_parse_match.scripts.common import basic_clean
    def alias_key(n):return basic_clean(re.sub(r'\([^)]*\)',' ',n))
    names=defaultdict(set)
    for p in merged_people.values():
        k=alias_key(p['canonical_name'])
        if k:names[k].add(p['person_id'])
    unique={n:next(iter(ids)) for n,ids in names.items() if len(ids)==1}
    aliases=[];primary=set()
    for p in people:
        norm=basic_clean(p['canonical_name']);primary.add((p['person_id'],norm))
        aliases.append({'person_id':p['person_id'],'alias':p['canonical_name'],'alias_norm':norm,
                        'alias_type':'primary','source':'imdb_name_basics','observed_count':'1'})
    observations=Counter();spelling={}
    for line in (OUT/'pages.jsonl').open(encoding='utf-8'):
        page=json.loads(line)
        for field in ('directors','actors','writers','producers'):
            for n in page.get(field) or []:
                pid=unique.get(alias_key(n));norm=basic_clean(n)
                if pid and pid in person_ids and n.strip() and (pid,norm) not in primary:
                    observations[pid,norm]+=1;spelling[pid,norm]=n.strip()
    for (pid,norm),n in observations.items():
        aliases.append({'person_id':pid,'alias':spelling[pid,norm],'alias_norm':norm,'alias_type':'page_name','source':'amazon_page','observed_count':str(n)})
    candidates['person_alias']=aliases
    del names,unique,merged_people
    # Recalculate complete person counts from the union, not by adding delta counts.
    edge_keys={(r['person_id'],r['movie_id'],r['role']) for r in candidates['movie_person']}
    for batch in pq.ParquetFile(PUBLIC/'movie_person.parquet').iter_batches(batch_size=30000,columns=['person_id','movie_id','role']):
        edge_keys.update((r['person_id'],r['movie_id'],r['role']) for r in batch.to_pylist() if r['person_id'] in person_ids)
    counts=person_counts(edge_keys)
    for incoming in people:
        old=old_people.get((incoming['person_id'],))
        row=dict(old or incoming)
        row.update(counts[incoming['person_id']])
        incoming.clear();incoming.update(row)
    del edge_keys,counts,old_people
    old_movies=load_old('movie',{key('movie',r) for r in candidates['movie']})
    candidates['movie']=[merge_movie(old_movies[key('movie',r)],r) if key('movie',r) in old_movies else r for r in candidates['movie']]
    affected={r['movie_id'] for r in candidates['movie']}
    old_assertions={}
    for batch in pq.ParquetFile(PUBLIC/'field_assertion.parquet').iter_batches(batch_size=30000):
        old_assertions.update({r['assertion_id']:r for r in batch.to_pylist() if r['entity_type']=='movie' and r['entity_id'] in affected})
    candidates['field_assertion'],all_assertions=reconcile_assertions(old_assertions.values(),candidates['field_assertion'])
    # Incoming selections may reference renamed Amazon assertions for new source pages.
    selections={}
    for batch in pq.ParquetFile(PUBLIC/'field_selection.parquet').iter_batches(batch_size=30000):
        selections.update({r['selection_id']:r for r in batch.to_pylist() if r['entity_type']=='movie' and r['entity_id'] in affected})
    by_field=defaultdict(list)
    for r in all_assertions.values():by_field[r['entity_id'],r['field_name']].append(r)
    for incoming in candidates['field_selection']:
        row=dict(selections.get(incoming['selection_id'],incoming))
        assertions=by_field[row['entity_id'],row['field_name']]
        if row['chosen_assertion_id'] not in all_assertions:
            matches=[r for r in assertions if r['candidate_value']==row['chosen_value']]
            if not matches:raise ValueError('Selected field has no provenance')
            row['chosen_assertion_id']=matches[0]['assertion_id']
        row['candidate_count']=str(len(assertions))
        incoming.clear();incoming.update(row)
    gc.collect()
    return candidates


def publish_tables(candidates):
    plan={}
    reference_only={'review','review_mapping','reviewer'}
    for name in KEYS:
        status('partition_operations',table=name)
        schema=pq.read_schema(PUBLIC/f'{name}.parquet')
        file=PACKAGE/f'{name}.parquet'
        if name in ('review','review_mapping'):
            shutil.copyfile(STAGING/f'{name}.parquet',file)
            data=None;n=pq.ParquetFile(file).metadata.num_rows
        else:
            data=records(STAGING/f'{name}.parquet') if name=='source_record' else candidates[name]
            n=write(file,data,schema)
        if name in reference_only:
            inserts=[];updates=[];refs=data
            write(PACKAGE/'insert'/f'{name}.parquet',[],schema)
            write(PACKAGE/'update'/f'{name}.parquet',[],schema)
            (PACKAGE/'reference').mkdir(exist_ok=True)
            shutil.copyfile(file,PACKAGE/'reference'/f'{name}.parquet')
            counts={'insert':0,'update':0,'reference':n}
        else:
            if name=='source_record':
                # Archived review blocks and file records were copied from baseline exactly.
                inserts=[r for r in data if r['source_type']=='amazon_html']
                updates=[];refs=[r for r in data if r['source_type']!='amazon_html']
                wanted=pa.array([r['source_record_id'] for r in data])
                old_ids=set()
                for batch in pq.ParquetFile(PUBLIC/'source_record.parquet').iter_batches(batch_size=50000,columns=['source_record_id']):
                    column=batch.column(0)
                    old_ids.update(pc.filter(column,pc.is_in(column,value_set=wanted)).to_pylist())
                if any(r['source_record_id'] in old_ids for r in inserts) or any(r['source_record_id'] not in old_ids for r in refs):
                    raise ValueError('Source ID overlap/reference check failed')
                del old_ids
            else:
                old=load_old(name,{key(name,r) for r in data})
                inserts=[];updates=[];refs=[]
                for r in data:
                    before=old.get(key(name,r))
                    if before is None:inserts.append(r)
                    elif name=='movie_person':
                        # Preserve existing credit annotations on overlapping keys.
                        r.clear();r.update(before);refs.append(r)
                    elif name=='person_alias':
                        if r['alias_type']=='page_name':
                            r['observed_count']=str(int(before['observed_count'])+int(r['observed_count']))
                            updates.append(r)
                        else:r.clear();r.update(before);refs.append(r)
                    elif same(r,before):refs.append(r)
                    else:updates.append(r)
                # Persist preserved annotations as well as final full-history aggregates.
                write(file,data,schema)
            counts={}
            for kind,values in (('insert',inserts),('update',updates),('reference',refs)):
                counts[kind]=write(PACKAGE/kind/f'{name}.parquet',values,schema)
        before=pq.ParquetFile(PUBLIC/f'{name}.parquet').metadata.num_rows
        plan[name]={'primary_key':list(KEYS[name]),'rows':n,'operations':counts,
                    'canonical_before':before,'canonical_after':before+counts['insert'],
                    'sha256':digest(file),'schema':str(schema.remove_metadata()),
                    'files':{kind:{'path':f'{kind}/{name}.parquet','sha256':digest(PACKAGE/kind/f'{name}.parquet')} for kind in ('insert','update','reference')}}
        del data,inserts,updates,refs
        gc.collect()
    return plan


def validate(plan):
    status('validate_delta')
    data={name:records(PACKAGE/f'{name}.parquet') for name in KEYS}
    ids={}
    for name,values in data.items():
        keys=[key(name,r) for r in values]
        if len(keys)!=len(set(keys)) or any(any(v in (None,'') for v in k) for k in keys):
            raise ValueError(f'Duplicate/empty primary key: {name}')
        if len(keys)!=plan[name]['rows'] or sum(plan[name]['operations'].values())!=len(keys):
            raise ValueError(f'Operation partition mismatch: {name}')
        if not pq.read_schema(PACKAGE/f'{name}.parquet').equals(pq.read_schema(PUBLIC/f'{name}.parquet'),check_metadata=False):
            raise ValueError(f'Schema mismatch: {name}')
        ids[name]=set(keys)
    old_movies=set(pq.read_table(PUBLIC/'movie.parquet',columns=['movie_id']).column(0).to_pylist())
    old_people=set(pq.read_table(PUBLIC/'person.parquet',columns=['person_id']).column(0).to_pylist())
    movies=old_movies|{r['movie_id'] for r in data['movie']}
    people=old_people|{r['person_id'] for r in data['person']}
    products={r['product_id'] for r in data['product']}
    reviewers={r['reviewer_id'] for r in data['reviewer']}
    sources={r['source_record_id'] for r in data['source_record']}
    review_by_id={r['review_id']:r for r in data['review']}
    assert len(products)==9316 and len(review_by_id)==296114
    assert all(r['source_record_id'] in sources for r in data['product'])
    assert all(r['product_id'] in products and r['movie_id'] in movies for r in data['product_movie'])
    assert all(r['movie_id'] in movies and r['person_id'] in people for r in data['movie_person'])
    assert all(r['person_id'] in people for r in data['person_alias'])
    assert all(r['product_id'] in products and r['reviewer_id'] in reviewers for r in data['review'])
    raw_sources={(r['entity_hint'],r['raw_locator']) for r in data['source_record'] if r['source_type']=='amazon_review'}
    mapped=set()
    for r in data['review_mapping']:
        rev=review_by_id[r['logical_review_id']]
        assert (r['product_id'],r['reviewer_id'])==(rev['product_id'],rev['reviewer_id'])
        assert (r['product_id'],r['match_evidence'].split(';')[-1]) in raw_sources
        mapped.add(r['logical_review_id'])
    assert mapped==set(review_by_id) and len(raw_sources)==len(review_by_id)
    assert all(r['entity_id'] in movies and r['source_record_id'] in sources for r in data['field_assertion'])
    old_assertions=load_old('field_assertion',{(r['chosen_assertion_id'],) for r in data['field_selection']})
    assertions={r['assertion_id']:r for r in old_assertions.values()}
    assertions.update({r['assertion_id']:r for r in data['field_assertion']})
    for r in data['field_selection']:
        chosen=assertions[r['chosen_assertion_id']]
        assert (chosen['entity_id'],chosen['field_name'],chosen['candidate_value'])==(r['entity_id'],r['field_name'],r['chosen_value'])
    assert all(r['source_entity_id'] in products and (r['decision']!='accept' or r['target_entity_id'] in movies) for r in data['merge_decision'])
    # Check the classified sidecar's coverage independently of matched-only tables.
    classified=list(csv.DictReader((OUT/'classification.csv').open(encoding='utf-8-sig')))
    assert {r['asin'] for r in classified}==products
    assert len(classified)==len(products)
    assert plan['movie']['operations']['insert']==1278
    assert plan['person']['operations']['insert']==6408
    assert plan['movie_person']['operations']['insert']==21271
    assert all(plan[t]['operations']['insert']==0 for t in ('review','review_mapping','reviewer'))
    matched_products={r['product_id'] for r in data['product_movie']}
    valid_scores=Counter('missing' if r['score'] is None else 'out_of_range' if not 1<=r['score']<=5 else 'valid' for r in data['review'])
    return {'status':'passed','checked_at':now(),'new_products':len(products),'raw_review_rows':len(review_by_id),
            'reviews_on_matched_products':sum(r['product_id'] in matched_products for r in data['review']),
            'reviewers_reused':len(reviewers),'source_types':dict(Counter(r['source_type'] for r in data['source_record'])),
            'classification':dict(Counter(r['decision'] for r in classified)),
            'review_score_quality':dict(valid_scores),'review_ids_preserved':True,
            'primary_keys_unique':True,'foreign_keys_passed':True,'review_line_locators_resolved':True,
            'base_schema_compatible':True,'canonical_review_count_unchanged':True,
            'expected_a_c_review_count':6238320+len(review_by_id),'database_loaded':False}


def main():
    guards=preflight()
    build_staging()
    candidates=reconcile()
    plan=publish_tables(candidates)
    del candidates;gc.collect()
    quality=validate(plan)
    status('verify_baseline_unchanged')
    if guards!=source_guard():raise ValueError('Baseline Parquet files changed during delta preparation')
    if digest(PUBLIC/'_manifest.json')!=json.loads((DEST/'metadata-manifest.json').read_text(encoding='utf-8'))['base_manifest_sha256']:
        raise ValueError('Baseline manifest changed during delta preparation')
    quality['baseline_sha256_rechecked_unchanged']=True
    for name in ('classification.csv','review.csv','ambiguous.csv','unmatched.csv'):
        checked_copy(OUT/name,PACKAGE/'sidecars'/name)
    save(PACKAGE/'validation.json',quality)
    document={'package_type':'base_bound_incremental_delta','dataset_version':'p4-incremental-20261227',
              'status':'validated_not_loaded','created_at':now(),'fingerprint':FINGERPRINT,
              'base_manifest_sha256':digest(PUBLIC/'_manifest.json'),'tables':plan,'validation':quality}
    save(PACKAGE/'_manifest.json',document)
    save(PACKAGE/'load-plan.json',{'status':'prepared_not_applied','fingerprint':FINGERPRINT,
         'precondition':'Verify the exact baseline manifest and table hashes in ../inputs.json before applying. Refuse another base. Record applied delta fingerprint transactionally; do not apply the same delta twice.',
         'canonical_public_package':'Apply insert/update files by primary key; reference files contain existing public rows and must not be appended.',
         'A_C':'Activate all 296114 reviews and corresponding review_mapping rows by original IDs for the 9316 new products. Activate reference source_record rows whose source_type is amazon_review; shared file records and all reviewer rows are reused.',
         'B':'Merge metadata, then rebuild review deduplication and aggregates for all 4599 affected movie IDs using old plus new editions. No blind append to fact_review.',
         'updates':'Updated movie/person rows already contain full-history edition/participation counts. Do not add these counts again. field_selection candidate counts include baseline plus delta assertion identities.',
         'sidecars':'Append classified ASIN decisions using sidecars/classification.csv; review.csv is classification review queue, not customer reviews.',
         'order':['source_record','person','movie','product','reviewer','product_movie','movie_person','person_alias','review','review_mapping','field_assertion','field_selection','merge_decision'],
         'tables':{name:{'primary_key':item['primary_key'],'operations':item['operations'],'files':item['files']} for name,item in plan.items()},
         'database_loaded':False})
    save(DEST/'warehouse-status.json',{'status':'delta_package_ready_not_loaded','updated_at':now(),'fingerprint':FINGERPRINT,'package':str(PACKAGE),'validation':quality,'database_loaded':False})
    print(json.dumps(quality,ensure_ascii=False,indent=2),flush=True)


if __name__=='__main__':
    with exclusive(DEST/'metadata.lock'),exclusive(DEST/'warehouse.lock'):
        try:main()
        except BaseException:
            save(DEST/'warehouse-status.json',{'status':'failed','updated_at':now(),'fingerprint':FINGERPRINT,'error':traceback.format_exc(),'database_loaded':False})
            raise
