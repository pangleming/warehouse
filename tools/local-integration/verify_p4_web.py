"""Check live new-version Web metadata, stored query evidence and real orchestrated queries."""
import json
from urllib.request import Request,urlopen
from p4_release import *

def get(path,body=None):
    request=Request('http://127.0.0.1:8088'+path,data=json.dumps(body).encode() if body else None,headers={'Content-Type':'application/json'})
    with urlopen(request,timeout=180) as response:return json.load(response)

def main():
    meta=get('/api/meta')
    assert all(v['online'] for v in meta['engines'].values())
    assert meta['warehouse']['dataset_version']==VERSION
    assert meta['warehouse']['tables']['product']==207720
    assert meta['warehouse']['tables']['review']==7880399
    performance=get('/api/performance');assert len(performance['queries'])==54
    statuses={}
    for row in performance['queries']:
        for result in row['engines'].values():statuses[result['status']]=statuses.get(result['status'],0)+1
    assert statuses=={'ok':158,'unsupported':4},statuses
    evidence=get('/api/evidence')
    evidence_counts={}
    for engine in ('A','B','C'):
        entries=evidence[engine]
        assert entries and all('data' in e and not e.get('error') and not e.get('missing') for e in entries),(engine,entries)
        measured=[e for e in entries if e['title']=='当前数据集查询实测']
        assert len(measured)==1 and len(measured[0]['data']['rows'])==54
        evidence_counts[engine]=len(entries)
    for q in ('G01','L02'):
        rows=get('/api/query',dict(query_id=q,params={'limit':500} if q=='G01' else {},engines=['A','B','C']))
        assert all(r['status']=='ok' for r in rows['results'].values()),rows
        assert rows['results']['A']['rows']==rows['results']['B']['rows']==rows['results']['C']['rows']
    save(REL/'web-verification.json',dict(status='passed',checked_at=now(),dataset_version=VERSION,
         web='http://127.0.0.1:8088',calls=statuses,public_counts=meta['warehouse']['tables'],engines_online=['A','B','C'],evidence_reports=evidence_counts))
    print('PASS: new dataset metadata, 54 measured queries, unified result and classification orchestration')

if __name__=='__main__':main()
