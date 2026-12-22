"""Export actual A fixtures, contract and OpenAPI for B/C implementers."""
import json
import httpx
from .common import ROOT,write_json
from .contract import VERSION,EXAMPLES,row_schema,contract


def main():
    folder=ROOT/'integration';folder.mkdir(exist_ok=True)
    with httpx.Client(base_url='http://127.0.0.1:8001',trust_env=False,timeout=60) as client:
        r=client.get('/metadata');r.raise_for_status();meta=r.json()
        write_json(folder/'contract-v1.json',contract())
        r=client.get('/openapi.json');r.raise_for_status();write_json(folder/'openapi-a.json',r.json())
        fixtures=dict(contract_version=VERSION,dataset_version=meta['dataset_version'],fingerprint=meta['fingerprint'],scope=meta['scope'],cases=[],errors=[])
        cases=[(qid,qid,dict(p,limit=5)) for qid,p in EXAMPLES.items()]
        cases += [('actor_pairs','actor_combinations',dict(genre='Action',combination_size=2,limit=5)),
                  ('review_quarter','review_window',dict(date_from='2011-01-01',date_to='2012-01-01',time_grain='quarter',limit=100)),
                  ('review_weekday','review_window',dict(date_from='2011-01-01',date_to='2012-01-01',time_grain='weekday',limit=100)),
                  ('empty_result','movie_search',dict(title='__no_such_film_zz983847__',limit=5)),
                  ('series_all','series_lineage',dict(limit=100)),
                  ('zero_reviews','movie_rating',dict(movie_id='tt0002130',limit=5)),
                  ('positive_proxy','movie_filters',dict(has_positive_score=True,min_reviews=1,limit=5))]
        for name,qid,params in cases:
            request=dict(query_id=qid,params=params,variant='baseline')
            r=client.post('/query',json=request);r.raise_for_status();response=r.json()
            fixtures['cases'].append(dict(name=name,request=request,response=response,row_schema=row_schema(qid,params)))
            print('Exported '+name,flush=True)
        errors=[('unknown_query',dict(query_id='raw_sql',params={}),422),
                ('missing_movie',dict(query_id='movie_rating',params={}),422),
                ('bad_limit',dict(query_id='movies_by_year',params=dict(limit=1001)),422),
                ('unknown_movie',dict(query_id='movie_rating',params=dict(movie_id='not-in-snapshot')),404),
                ('bad_date',dict(query_id='review_window',params=dict(date_from='2011-02-30',date_to='2012-01-01')),422),
                ('unrelated_filter',dict(query_id='movies_by_year',params=dict(genre='Action')),422)]
        for name,request,status in errors:
            r=client.post('/query',json=request);assert r.status_code==status
            fixtures['errors'].append(dict(name=name,request=request,status=status,code=r.json()['error']['code']))
        write_json(folder/'fixtures-v1.json',fixtures)
        write_json(folder/'dataset-lock.json',dict(contract_version=VERSION,metadata=meta,
                  source_files=json.loads((ROOT/'output/package-lock.json').read_text(encoding='utf-8'))['tables']))
        write_json(folder/'engines.example.json',dict(contract_version=VERSION,engines=[
            dict(name='A',engine='opengauss',url='http://127.0.0.1:8001'),
            dict(name='B',engine='spark',url='http://127.0.0.1:8002'),
            dict(name='C',engine='neo4j',url='http://127.0.0.1:8003')]))
    print(f'Exported {len(cases)} actual success cases and {len(errors)} errors.')


if __name__=='__main__':main()
