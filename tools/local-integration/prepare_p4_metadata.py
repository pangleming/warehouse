"""Prepare isolated P4 metadata, without publishing or loading any warehouse."""
from pathlib import Path
from datetime import datetime
from collections import Counter
from contextlib import redirect_stdout, redirect_stderr
import csv
import gzip
import hashlib
import json
import os
import runpy
import shutil
import sys
import traceback

from task_lock import exclusive

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT / 'outputs/integration/baseline-20261226'
SUP = ROOT / 'outputs/integration/p4-supplement-20261227-0700'
DEST = ROOT / 'outputs/integration/p4-incremental-20261227'
OUT = DEST / 'data/full/out'
CODE = DEST / 'code/python'
RAW = BASE / 'data/raw'


def now():
    return datetime.now().astimezone().isoformat()


def digest(path):
    with path.open('rb') as handle:
        return hashlib.file_digest(handle, 'sha256').hexdigest()


def save(path, doc):
    tmp = path.with_suffix(path.suffix + '.partial')
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding='utf-8')
    tmp.replace(path)


def rows(name, directory=OUT):
    with (directory / name).open(encoding='utf-8-sig', newline='') as handle:
        return list(csv.DictReader(handle))


def unique(records, key):
    values = [key(row) for row in records]
    if len(set(values)) != len(values):
        raise ValueError('Duplicate primary key in metadata output')
    return set(values)


def checked_copy(source, target):
    expected = digest(source)
    if target.exists():
        if digest(target) != expected:
            raise ValueError(f'Refusing to replace different input: {target}')
    else:
        target.parent.mkdir(parents=True, exist_ok=True)
        temp = target.with_suffix(target.suffix + '.partial')
        shutil.copyfile(source, temp)
        if digest(temp) != expected:
            raise ValueError(f'Copy verification failed: {source}')
        temp.replace(target)
    return expected


def prepare():
    import pyarrow.parquet as pq
    for directory in (OUT, DEST/'logs', DEST/'checkpoints', CODE):
        directory.mkdir(parents=True, exist_ok=True)
    baseline_out = BASE / 'data/full/out'
    protected = [baseline_out/name for name in
                 ('pages.jsonl', 'classification.csv', 'matched.csv', 'persons.csv', 'person_roles.csv')]
    protected += [BASE/'data/full/warehouse/_manifest.json']
    guard = {str(p): digest(p) for p in protected}
    pages_hash = digest(SUP/'pages.jsonl')
    summary = json.loads((SUP/'summary.json').read_text(encoding='utf-8-sig'))
    if summary['status'] != 'complete' or pages_hash != summary['output_sha256']:
        raise ValueError('Supplement parser output has changed or is incomplete')
    records = [json.loads(line) for line in (SUP/'pages.jsonl').open(encoding='utf-8') if line.strip()]
    asins = unique(records, lambda row: row['asin'])
    old = set(pq.read_table(BASE/'data/full/warehouse/product.parquet', columns=['product_id']).column(0).to_pylist())
    if asins & old:
        raise ValueError('This delta expects entirely new ASINs; overlap requires an explicit update policy')
    if len(records) != summary['counts']['valid']:
        raise ValueError('Supplement count does not match parser summary')
    files = {}
    for folder in ('asin_parse_match', 'pipeline'):
        for source in sorted((BASE/'code/python'/folder).rglob('*.py')):
            relative = source.relative_to(BASE/'code/python')
            files[str(relative)] = checked_copy(source, CODE/relative)
    for name in ('imdb_title_index.pkl', 'imdb_title_key_types.pkl'):
        files[name] = checked_copy(baseline_out/name, OUT/name)
    checked_copy(SUP/'pages.jsonl', OUT/'pages.jsonl')
    raw_files = {name: {'path': str(RAW/name), 'size': (RAW/name).stat().st_size}
                 for name in ('title.crew.tsv.gz', 'title.principals.tsv.gz', 'name.basics.tsv.gz')}
    identity = {'pages_sha256': pages_hash, 'code_and_index_sha256': files,
                'baseline_protected_sha256': guard, 'imdb_raw': raw_files}
    input_hash = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    path = DEST/'inputs.json'
    if path.exists() and json.loads(path.read_text(encoding='utf-8'))['input_hash'] != input_hash:
        raise ValueError('Input identity changed; use a separate delta directory')
    save(path, {'input_hash': input_hash, 'created_at': now(), 'new_asins': len(asins), **identity})
    os.environ.update(DATA_DIR=str(BASE/'data'), OUT_DIR=str(OUT),
                      WAREHOUSE_DIR=str(DEST/'data/full/warehouse'), RAW_HTML_DIR=str(SUP/'raw_html'))
    sys.path.insert(0, str(CODE))
    return input_hash, guard


def filter_tsv(source, destination, predicate):
    count = 0
    with gzip.open(source, 'rt', encoding='utf-8', errors='strict') as reader, destination.open('w', encoding='utf-8', newline='') as writer:
        next(reader)
        for line in reader:
            parts = line.rstrip('\n').split('\t')
            if predicate(parts):
                writer.write(line)
                count += 1
    print(f'{source.name}: retained {count:,} records', flush=True)


def extract_people():
    # Matcher's candidate filters serve scoring. Export complete credits for accepted titles.
    titles = {r['imdb_tconst'] for r in rows('matched.csv')}
    needed = set()
    def crew(parts):
        if parts[0] not in titles:
            return False
        for item in parts[1:3]:
            needed.update(n for n in item.split(',') if n and n != '\\N')
        return True
    def principals(parts):
        if parts[0] not in titles:
            return False
        needed.add(parts[2])
        return True
    filter_tsv(RAW/'title.crew.tsv.gz', OUT/'_crew_filtered.tsv', crew)
    filter_tsv(RAW/'title.principals.tsv.gz', OUT/'_principals_filtered.tsv', principals)
    filter_tsv(RAW/'name.basics.tsv.gz', OUT/'_names_filtered.tsv', lambda p: p[0] in needed)


def validate(guard):
    pages = {json.loads(line)['asin'] for line in (OUT/'pages.jsonl').open(encoding='utf-8')}
    classification = rows('classification.csv')
    assert unique(classification, lambda r:r['asin']) == pages
    groups = {name: rows(name+'.csv') for name in ('movies', 'review', 'matched', 'ambiguous', 'unmatched')}
    movies = unique(groups['movies'], lambda r:r['asin'])
    assert movies == {r['asin'] for r in classification if r['is_movie'] == '1'}
    assert unique(groups['review'], lambda r:r['asin']) == {r['asin'] for r in classification if r['decision'] == 'review'}
    partition = [unique(groups[name], lambda r:r['asin']) for name in ('matched', 'ambiguous', 'unmatched')]
    assert set.union(*partition) == movies and sum(map(len, partition)) == len(movies)
    titles = {r['imdb_tconst'] for r in groups['matched']}
    persons = rows('persons.csv')
    edges = rows('person_roles.csv')
    person_ids = unique(persons, lambda r:r['person_key'])
    edge_ids = unique(edges, lambda r:(r['person_key'], r['imdb_tconst'], r['role']))
    assert all(r['person_key'] in person_ids and r['imdb_tconst'] in titles for r in edges)
    assert all(r['person_key'] == r['imdb_nconst'] for r in persons)
    # Verify exported role keys against all retained authoritative crew/principals rows.
    expected = set()
    with (OUT/'_crew_filtered.tsv').open(encoding='utf-8') as handle:
        for line in handle:
            p = line.rstrip('\n').split('\t')
            for field, role in ((p[1], 'director'), (p[2], 'writer')):
                expected.update((n,p[0],role) for n in field.split(',') if n and n != '\\N')
    with (OUT/'_principals_filtered.tsv').open(encoding='utf-8') as handle:
        for line in handle:
            p = line.rstrip('\n').split('\t')
            expected.add((p[2],p[0],p[3]))
    assert expected == edge_ids, 'Missing or unexpected person-role edges'
    old_out = BASE/'data/full/out'
    old_titles = {r['imdb_tconst'] for r in rows('matched.csv', old_out)}
    old_people = {r['person_key'] for r in rows('persons.csv', old_out)}
    old_edges = {(r['person_key'],r['imdb_tconst'],r['role']) for r in rows('person_roles.csv', old_out)}
    assert guard == {p:digest(Path(p)) for p in guard}, 'Protected baseline files changed'
    report = {'status':'passed', 'checked_at':now(), 'page_count':len(pages),
              'classification':dict(Counter(r['decision'] for r in classification)),
              'matching':{k:len(groups[k]) for k in ('matched','ambiguous','unmatched')},
              'unique_matched_titles':len(titles), 'new_title_ids':len(titles-old_titles),
              'existing_title_ids':len(titles & old_titles),
              'matched_product_title_types':dict(Counter(r['imdb_type'] for r in groups['matched'])),
              'persons':len(person_ids), 'new_person_ids':len(person_ids-old_people),
              'existing_person_ids':len(person_ids & old_people),
              'person_role_edges':len(edges), 'new_person_role_keys':len(edge_ids-old_edges),
              'existing_person_role_keys':len(edge_ids & old_edges),
              'people_missing_profile':sum(not r['primary_name'] for r in persons),
              'baseline_files_unchanged':True, 'database_loaded':False,
              'person_aggregate_scope':'delta matched titles only; merge relationships and recalculate counts, never overwrite full-history counts with these counts'}
    save(DEST/'validation.json', report)
    outputs = {p.name:{'bytes':p.stat().st_size,'sha256':digest(p)} for p in sorted(OUT.iterdir()) if p.suffix in ('.csv','.jsonl')}
    save(DEST/'metadata-manifest.json', {'status':'metadata_ready_not_loaded', 'created_at':now(),
         'base_manifest_sha256':digest(BASE/'data/full/warehouse/_manifest.json'),
         'input_hash':json.loads((DEST/'inputs.json').read_text(encoding='utf-8'))['input_hash'],
         'outputs':outputs, 'validation':report})
    print(json.dumps(report,ensure_ascii=False,indent=2), flush=True)


def main():
    fingerprint, guard = prepare()
    scripts = CODE/'asin_parse_match/scripts'
    stages = [
        ('classify', lambda: runpy.run_path(str(scripts/'classify.py'), run_name='__main__'), ['classification.csv','movies.csv','review.csv']),
        ('match_imdb', lambda: runpy.run_path(str(scripts/'match_imdb.py'), run_name='__main__'), ['matched.csv','ambiguous.csv','unmatched.csv']),
        ('extract_matched_people', extract_people, ['_crew_filtered.tsv','_principals_filtered.tsv','_names_filtered.tsv']),
        ('link_people', lambda: runpy.run_path(str(scripts/'link_people.py'), run_name='__main__'), ['persons.csv','person_roles.csv']),
    ]
    for name, action, products in stages:
        marker = DEST/'checkpoints'/f'{name}.json'
        if marker.exists():
            previous = json.loads(marker.read_text(encoding='utf-8'))
            if previous['input_hash'] != fingerprint or not all((OUT/p).is_file() for p in products):
                raise ValueError('Invalid checkpoint or changed input')
            print(f'SKIP {name}', flush=True)
            continue
        state = {'status':'running','stage':name,'pid':os.getpid(),'updated_at':now(),'input_hash':fingerprint,'database_loaded':False}
        save(DEST/'status.json', state)
        print(f'RUN {name}: {now()}', flush=True)
        try:
            with (DEST/'logs'/f'{name}.log').open('a',encoding='utf-8') as log, redirect_stdout(log), redirect_stderr(log):
                action()
            if not all((OUT/p).is_file() for p in products):
                raise ValueError(f'Missing {name} outputs')
        except BaseException:
            state.update(status='failed',updated_at=now(),error=traceback.format_exc())
            save(DEST/'status.json',state)
            raise
        state.update(status='complete',updated_at=now())
        save(marker,state)
        save(DEST/'status.json',state)
    validate(guard)
    save(DEST/'status.json',{'status':'metadata_ready_not_loaded','updated_at':now(),'pid':os.getpid(),'input_hash':fingerprint,'database_loaded':False})


if __name__ == '__main__':
    with exclusive(DEST/'metadata.lock'):
        main()
