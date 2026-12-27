"""Accept only a complete, equal-result rating retry into the recorded Spark cases."""
import json,shutil
from p4_release import *


def main():
    folder=RUNTIME/'paired-benchmarks'
    retry=json.loads((folder/'spark-rating-retry.json').read_text(encoding='utf-8'))
    current=json.loads((folder/'spark-paired.json').read_text(encoding='utf-8'))
    fingerprint=sha(WAREHOUSE/'_manifest.json')
    if retry['status']!='passed' or retry['manifest_sha256']!=fingerprint or current['manifest_sha256']!=fingerprint:
        raise ValueError('Retry incomplete or dataset identity mismatch')
    if len(retry['cases'])!=1:raise ValueError('Expected exactly one isolated retry case')
    case=retry['cases'][0]
    if case['name']!='movie_rating' or case['parameters']!={'movie_id':'tt0034583','limit':100}:
        raise ValueError('Retry changed case or parameters')
    if not case['same_results'] or not all(len(case[mode]['runs_ms'])==3 for mode in ('baseline','optimized')):
        raise ValueError('Retry lacks three same-result measurements per variant')
    archive=folder/'spark-four-case-before-retry.json'
    if not archive.exists():shutil.copy2(folder/'spark-paired.json',archive)
    for existing in current['cases']:
        existing.setdefault('environment',current['environment'])
    current['cases']=[c for c in current['cases'] if c['name']!='movie_rating']+[case]
    current['excluded_cases']=[c for c in current.get('excluded_cases',[]) if c['name']!='movie_rating']
    current.pop('error',None)
    current.update(status='passed',finished_at=now(),coverage='Five completed three-run paired cases',
                   retry_source=dict(file='spark-rating-retry.json',sha256=sha(folder/'spark-rating-retry.json'),
                                     environment=retry['environment']),
                   resource_note='First four cases used 2g driver/16 shuffle partitions and Windows-shared temporary storage; movie_rating used a separate 4g driver/64-partition session with container-local shuffle storage. Each baseline/optimized pair used the same resources and parameters. Interrupted attempts retained separately.')
    save(folder/'spark-paired.json',current)
    print('Verified and merged the complete rating pair; five Spark cases now recorded')


if __name__=='__main__':main()
