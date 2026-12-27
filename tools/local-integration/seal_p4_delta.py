"""Bind validated delta artifacts and exact baseline content to one replay ID."""
import hashlib
import json
from prepare_p4_metadata import DEST, OUT, digest, now, save
from task_lock import exclusive

WORK=DEST/'warehouse-delta'
PACKAGE=WORK/'package'


def main():
    status=json.loads((DEST/'warehouse-status.json').read_text(encoding='utf-8'))
    manifest=json.loads((PACKAGE/'_manifest.json').read_text(encoding='utf-8'))
    quality=json.loads((PACKAGE/'validation.json').read_text(encoding='utf-8'))
    inputs=json.loads((WORK/'inputs.json').read_text(encoding='utf-8'))
    if status['status']!='delta_package_ready_not_loaded' or quality['status']!='passed' or not quality['baseline_sha256_rechecked_unchanged']:
        raise ValueError('Cannot seal an unvalidated package')
    artifacts={}
    for name,table in manifest['tables'].items():
        artifacts[f'{name}.parquet']=table['sha256']
        artifacts.update({item['path']:item['sha256'] for item in table['files'].values()})
    for file in sorted((PACKAGE/'sidecars').glob('*.csv')):
        if digest(file)!=digest(OUT/file.name):raise ValueError('Sidecar differs from validated metadata')
        artifacts[file.relative_to(PACKAGE).as_posix()]=digest(file)
    for name,expected in artifacts.items():
        if digest(PACKAGE/name)!=expected:raise ValueError(f'Package artifact changed: {name}')
    identity={'input_fingerprint':inputs['fingerprint'],
              'baseline_sha256':{name:item['sha256'] for name,item in inputs['baseline_files'].items()},
              'artifact_sha256':artifacts}
    fingerprint=hashlib.sha256(json.dumps(identity,sort_keys=True).encode()).hexdigest()
    save(PACKAGE/'replay-identity.json',{'fingerprint':fingerprint,**identity})
    manifest.update(fingerprint=fingerprint,input_fingerprint=inputs['fingerprint'],sealed=True,
                    artifact_sha256=artifacts,replay_identity='replay-identity.json')
    save(PACKAGE/'_manifest.json',manifest)
    plan=json.loads((PACKAGE/'load-plan.json').read_text(encoding='utf-8'))
    plan.update(fingerprint=fingerprint,input_fingerprint=inputs['fingerprint'],
                artifact_sha256=artifacts,replay_identity='replay-identity.json')
    save(PACKAGE/'load-plan.json',plan)
    status.update(fingerprint=fingerprint,input_fingerprint=inputs['fingerprint'],sealed=True,updated_at=now())
    save(DEST/'warehouse-status.json',status)
    print(json.dumps({'status':'sealed_validated_not_loaded','fingerprint':fingerprint,
                      'verified_data_files':len(artifacts),'database_loaded':False},indent=2))


if __name__=='__main__':
    with exclusive(DEST/'metadata.lock'),exclusive(DEST/'warehouse.lock'):
        main()
