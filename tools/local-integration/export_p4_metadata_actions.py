"""Export key-based metadata merge plans after the isolated P4 ETL passes QA."""
import csv
import json
from collections import defaultdict
from pathlib import Path
from prepare_p4_metadata import BASE, DEST, OUT, digest, now, rows, save
from task_lock import exclusive


def export(name, fields, records):
    path = DEST/'merge-plan'/name
    path.parent.mkdir(exist_ok=True)
    with path.open('w',encoding='utf-8-sig',newline='') as handle:
        writer = csv.DictWriter(handle,fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)
    return {'rows':len(records),'sha256':digest(path),'bytes':path.stat().st_size}


def main():
    state = json.loads((DEST/'status.json').read_text(encoding='utf-8'))
    verification = json.loads((DEST/'validation.json').read_text(encoding='utf-8'))
    manifest = json.loads((DEST/'metadata-manifest.json').read_text(encoding='utf-8'))
    if state['status'] != 'metadata_ready_not_loaded' or verification['status'] != 'passed':
        raise ValueError('Metadata has not passed validation')
    for name, item in manifest['outputs'].items():
        if digest(OUT/name) != item['sha256']:
            raise ValueError(f'Metadata changed after validation: {name}')
    old_out=BASE/'data/full/out'
    old_titles={r['imdb_tconst'] for r in rows('matched.csv',old_out)}
    old_people={r['person_key'] for r in rows('persons.csv',old_out)}
    old_edges={(r['person_key'],r['imdb_tconst'],r['role']) for r in rows('person_roles.csv',old_out)}
    groups=defaultdict(list)
    for row in rows('matched.csv'):
        groups[row['imdb_tconst']].append(row)
    movies=[{'imdb_tconst':key,'action':'reuse' if key in old_titles else 'insert',
             'imdb_title':records[0]['imdb_title'],'imdb_type':records[0]['imdb_type'],
             'new_product_count':len(records),'new_asins':' | '.join(sorted(r['asin'] for r in records))}
            for key,records in sorted(groups.items())]
    people=[{'person_key':r['person_key'],'primary_name':r['primary_name'],
             'action':'reuse' if r['person_key'] in old_people else 'insert'} for r in rows('persons.csv')]
    edges=rows('person_roles.csv')
    new_edges=[r for r in edges if (r['person_key'],r['imdb_tconst'],r['role']) not in old_edges]
    artifacts={
        'movie-actions.csv':export('movie-actions.csv',['imdb_tconst','action','imdb_title','imdb_type','new_product_count','new_asins'],movies),
        'person-actions.csv':export('person-actions.csv',['person_key','primary_name','action'],people),
        'person-roles-insert.csv':export('person-roles-insert.csv',['person_key','imdb_tconst','role','ordering','character','role_source'],new_edges),
    }
    if len(new_edges) != verification['new_person_role_keys']:
        raise ValueError('Merge plan does not agree with verified relation counts')
    save(DEST/'merge-plan/manifest.json',{'status':'plan_only_not_applied','created_at':now(),
         'base_manifest_sha256':manifest['base_manifest_sha256'],'input_hash':manifest['input_hash'],
         'files':artifacts,'database_loaded':False,
         'notes':['Movie and person IDs marked reuse must retain the existing primary key.',
                  'Person aggregate columns in persons.csv cover delta titles only.',
                  'Relations already present are excluded from person-roles-insert.csv.',
                  'This is an upstream CSV metadata plan, not a loader-compatible Parquet warehouse or SQL load script.']})
    print(json.dumps(artifacts,ensure_ascii=False,indent=2))


if __name__=='__main__':
    with exclusive(DEST/'metadata.lock'):
        main()
