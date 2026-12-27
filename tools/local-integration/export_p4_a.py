"""Export action-tagged CSVs for psycopg2-only relational environment."""
import csv,json
import pyarrow.parquet as pq
from p4_release import *
from p4_delta_rules import key


def main():
    folder=REL/'a-staging';folder.mkdir(exist_ok=True)
    manifest=json.loads((DELTA/'_manifest.json').read_text(encoding='utf-8'))
    result={}
    for name,item in manifest['tables'].items():
        path=folder/f'{name}.csv'
        actions={}
        for action in ('insert','update'):
            cols=item['primary_key']
            for row in pq.read_table(DELTA/action/f'{name}.parquet',columns=cols).to_pylist():actions[key(name,row)]=action
        columns=pq.read_schema(DELTA/f'{name}.parquet').names
        counts={}
        with path.open('w',encoding='utf-8',newline='') as handle:
            writer=csv.writer(handle,lineterminator='\n')
            for batch in pq.ParquetFile(DELTA/f'{name}.parquet').iter_batches(batch_size=5000):
                for row in batch.to_pylist():
                    action=actions.get(key(name,row),'reference')
                    if name in ('review','review_mapping'):action='insert'
                    if name=='source_record' and row['source_type']=='amazon_review':action='insert'
                    counts[action]=counts.get(action,0)+1
                    writer.writerow([r'\N' if row[c] is None else row[c] for c in columns]+[action])
        result[name]={'columns':columns+['_action'],'rows':item['rows'],'actions':counts,'sha256':sha(path),'primary_key':item['primary_key']}
        print(name,counts,flush=True)
    with (folder/'genres.csv').open('w',encoding='utf-8',newline='') as handle:
        writer=csv.writer(handle,lineterminator='\n')
        for row in pq.read_table(DELTA/'insert/movie.parquet',columns=['movie_id','genres']).to_pylist():
            for genre in sorted(set((row['genres'] or '').split(','))):
                if genre and genre!='\\N':writer.writerow([row['movie_id'],genre])
    save(folder/'manifest.json',{'fingerprint':manifest['fingerprint'],'tables':result,'genres_sha256':sha(folder/'genres.csv')})


if __name__=='__main__':main()
