"""Live catalogue regression against new A/B/C services; preserve old version evidence."""
import argparse,json,sys
from collections import Counter
from p4_release import *
sys.path.insert(0,str(CODE/'app'))
import catalog,engine_remote as remote


def main():
    p=argparse.ArgumentParser();p.add_argument('--ids',default='');p.add_argument('--engines',default='A,B,C');args=p.parse_args()
    selected=set(args.ids.split(',')) if args.ids else None
    out=CODE.parent/'artifacts/query-verify.json'
    records=json.loads(out.read_text(encoding='utf-8')) if out.exists() else []
    prior={r['id']:r for r in records}
    for spec in catalog.QUERIES:
        if selected and spec['id'] not in selected:continue
        row=prior.get(spec['id'],dict(id=spec['id'],title=spec['title'],engines={}))
        params={v['name']:v['default'] for v in spec['params'] if v.get('default') is not None}
        row.update(params=params,checked_at=now(),dataset_version=VERSION)
        for engine in args.engines.split(','):
            mapping=spec['engines'].get(engine)
            if not mapping:row['engines'][engine]=dict(status='unsupported');continue
            native=remote.build_params(mapping.get('params',{}),params,engine,declared={p['name'] for p in spec['params']})
            result=remote.call(engine,mapping['query'],native)
            result.update(native_query=mapping['query'],native_params=native)
            row['engines'][engine]=result
            print(spec['id'],engine,result['status'],result.get('row_count'),result.get('wall_ms'),result.get('reason',''),flush=True)
        prior[row['id']]=row
        ordered=[prior[s['id']] for s in catalog.QUERIES if s['id'] in prior]
        save(out,ordered)
    statuses=Counter(v['status'] for r in prior.values() for v in r['engines'].values())
    failures=[dict(id=r['id'],engine=e,reason=v.get('reason')) for r in prior.values() for e,v in r['engines'].items() if v['status']=='error']
    report=dict(status='passed' if len(prior)==54 and statuses=={'ok':158,'unsupported':4} else 'needs_attention',
                checked_at=now(),dataset_version=VERSION,catalogue=len(prior),calls=dict(statuses),failures=failures)
    save(REL/'query-verification.json',report)
    print(json.dumps(report,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
