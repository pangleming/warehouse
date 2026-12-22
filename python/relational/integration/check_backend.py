"""Standalone: python check_backend.py --url http://127.0.0.1:8002 --engine spark.
Only httpx is required. Does not access A's code, credentials or database.
"""
import argparse
import json
import math
import time
from pathlib import Path
import httpx


def equal(left,right):
    if type(left) is bool or type(right) is bool:return type(left) is type(right) and left==right
    if isinstance(left,(int,float)) and isinstance(right,(int,float)):
        return math.isfinite(left) and math.isfinite(right) and math.isclose(left,right,rel_tol=1e-9,abs_tol=1e-6)
    if isinstance(left,list) and isinstance(right,list):
        return len(left)==len(right) and all(equal(a,b) for a,b in zip(left,right))
    if isinstance(left,dict) and isinstance(right,dict):
        return left.keys()==right.keys() and all(equal(left[k],right[k]) for k in left)
    return type(left) is type(right) and left==right


def schema_row(row,schema):
    assert isinstance(row,dict) and set(row)==set(schema['required']),'Row fields differ'
    types={'string':lambda v:isinstance(v,str),'boolean':lambda v:type(v) is bool,
           'integer':lambda v:type(v) is int,
           'number':lambda v:type(v) in (int,float) and math.isfinite(v),
           'null':lambda v:v is None}
    for key,definition in schema['properties'].items():
        allowed=definition['type'];allowed=[allowed] if isinstance(allowed,str) else allowed
        assert any(types[t](row[key]) for t in allowed),f'Wrong type: {key}'


def check(url,engine,folder):
    contract=json.loads((folder/'contract-v1.json').read_text(encoding='utf-8'))
    fixtures=json.loads((folder/'fixtures-v1.json').read_text(encoding='utf-8'))
    checks=[]
    with httpx.Client(base_url=url.rstrip('/'),trust_env=False,timeout=60) as client:
        def get(path):
            response=client.get(path);response.raise_for_status();return response.json()
        health=get('/health');assert health['status']=='ok' and health['engine']==engine
        remote=get('/contract');assert remote['contract_version']==contract['contract_version']
        meta=get('/metadata')
        assert meta['fingerprint']==fixtures['fingerprint'],'Different input fingerprint: results cannot be compared'
        assert meta['dataset_version']==fixtures['dataset_version']
        assert meta['contract_version']==contract['contract_version']
        catalog=get('/queries');assert set(catalog)==set(contract['queries']),'Query catalog mismatch'
        for qid,definition in contract['queries'].items():
            assert catalog[qid]['required_parameters']==definition['required_parameters']
            assert catalog[qid]['defaults']==definition['defaults']
            assert catalog[qid]['ordering']==definition['ordering']
            assert 'baseline' in catalog[qid]['variants']
        for case in fixtures['cases']:
            request=case['request']
            before=time.perf_counter();response=client.post('/query',json=request)
            elapsed=(time.perf_counter()-before)*1000
            response.raise_for_status();value=response.json()
            assert all(k in value for k in contract['success_required']),'Missing response envelope fields'
            assert value['engine']==engine and value['fingerprint']==fixtures['fingerprint']
            assert value['contract_version']==contract['contract_version']
            assert value['dataset_version']==fixtures['dataset_version'] and value['scope']==fixtures['scope']
            assert value['request_id'] and value['request_id']==response.headers.get('X-Request-ID')
            assert response.headers.get('X-Contract-Version')==contract['contract_version']
            assert value['query_id']==request['query_id'] and value['variant']=='baseline'
            assert value['returned_rows']==len(value['rows']) and type(value['returned_rows']) is int
            assert value['limit']==case['response']['limit']
            assert value['possibly_truncated']==case['response']['possibly_truncated']
            for row in value['rows']:schema_row(row,case['row_schema'])
            assert equal(value['rows'],case['response']['rows']),case['name']+' result mismatch'
            for key in ('execute_fetch_ms','service_ms'):
                assert type(value['timing'][key]) in (int,float) and math.isfinite(value['timing'][key]) and value['timing'][key]>=0
            checks.append(dict(name=case['name'],status='passed',client_roundtrip_ms=round(elapsed,3)))
        for case in fixtures['errors']:
            response=client.post('/query',json=case['request'])
            assert response.status_code==case['status'],case['name']
            error=response.json()['error']
            assert error['code']==case['code'] and error['request_id']==response.headers.get('X-Request-ID')
        # Optimized implementations are optional for B/C, but must be honest and equivalent if advertised.
        for case in fixtures['cases']:
            qid=case['request']['query_id']
            if 'optimized' not in catalog[qid]['variants']:continue
            response=client.post('/query',json=dict(case['request'],variant='optimized'))
            response.raise_for_status();value=response.json()
            assert value['variant']=='optimized' and equal(value['rows'],case['response']['rows']),case['name']
    return dict(status='passed',url=url,engine=engine,contract_version=contract['contract_version'],
                fingerprint=fixtures['fingerprint'],checks=checks,error_cases=len(fixtures['errors']),
                note='Compatibility verification only. Client times here are not controlled performance benchmarks.')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url',required=True)
    parser.add_argument('--engine',choices=['opengauss','spark','neo4j'],required=True)
    parser.add_argument('--output',type=Path,default=Path('compatibility-result.json'))
    args=parser.parse_args()
    try:report=check(args.url,args.engine,Path(__file__).resolve().parent)
    except Exception as error:
        report=dict(status='failed',url=args.url,engine=args.engine,reason=str(error))
    args.output.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(report,ensure_ascii=True,indent=2))
    raise SystemExit(0 if report['status']=='passed' else 1)


if __name__=='__main__':main()
