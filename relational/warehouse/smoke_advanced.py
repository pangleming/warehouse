import json
import httpx
from .common import ROOT,write_json
from .benchmark import CASES,signature


def main():
    checks=[]
    with httpx.Client(base_url='http://127.0.0.1:8001',trust_env=False,timeout=60) as client:
        for name,qid,params,variants in CASES:
            results=[]
            for variant in ('baseline','optimized'):
                r=client.post('/query',json=dict(query_id=qid,params=params,variant=variant));r.raise_for_status()
                value=r.json();assert value['variant']==variant
                results.append(signature(value['rows']))
            assert results[0]==results[1],name
            checks.append(dict(case=name,equal_http_results=True))
        for qid in ('series_lineage','classification_scope'):
            r=client.post('/query',json=dict(query_id=qid,params={}));r.raise_for_status()
            if qid=='series_lineage':assert r.json()['returned_rows']==8
            else:assert sum(x['logical_review_count'] for x in r.json()['rows'])==22152
        for params in (dict(date_from='2011-02-30',date_to='2012-01-01'),dict(date_from='2012-01-01',date_to='2011-01-01')):
            assert client.post('/query',json=dict(query_id='review_window',params=params)).status_code==422
        assert client.post('/query',json=dict(query_id='actor_combinations',params={})).status_code==422
        assert client.post('/query',json=dict(query_id='movie_filters',params=dict(actor_id="' OR 1=1 --"))).json()['rows']==[]
        for path in ('/performance','/benchmark','/benchmark/chart','/docs','/queries'):
            r=client.get(path);r.raise_for_status()
            if path.endswith('chart'):assert r.content.startswith(b'\x89PNG')
        assert len(client.get('/queries').json())==16
    report=dict(status='passed',checks=checks,query_count=16,series_seed_count=8,
                classification_review_counts_reconcile=True,invalid_dates_rejected=True,
                dashboard_and_chart_available=True)
    write_json(ROOT/'output/advanced-api-verification.json',report)
    print(json.dumps(report,indent=2))


if __name__=='__main__':main()
