"""Freeze repaired code/evidence and merge only delta metadata into a new public package."""
import csv,json,os,shutil
import pyarrow as pa
import pyarrow.parquet as pq
from p4_release import *
from p4_delta_rules import key
from task_lock import exclusive


def main():
    REL.mkdir(exist_ok=True)
    marker=REL/'public-package-verification.json'
    manifest=json.loads((DELTA/'_manifest.json').read_text(encoding='utf-8'))
    replay=identity()
    if not manifest.get('sealed') or manifest['fingerprint']!=replay['fingerprint']:
        raise ValueError('Unsealed/inconsistent delta')
    if marker.exists():
        previous=json.loads(marker.read_text(encoding='utf-8'))
        if previous['delta_fingerprint']!=replay['fingerprint'] or sha(WAREHOUSE/'_manifest.json')!=previous['manifest_sha256']:
            raise ValueError('Existing release differs')
        phase('prepare','complete',reused=True);return
    phase('prepare',detail='Verify source baseline, delta, and accepted query-repair evidence')
    final=json.loads((BASE/'query-repair/final-web-verification.json').read_text(encoding='utf-8'))
    if final.get('status')!='passed' or final.get('call_statuses')!={'ok':158,'unsupported':4}:
        raise ValueError('Reviewed first-version acceptance is incomplete')
    for filename,digest in replay['baseline_sha256'].items():
        if sha(BASE/'data/full/warehouse'/filename)!=digest:raise ValueError('Baseline content changed: '+filename)
    for filename,digest in replay['artifact_sha256'].items():
        if sha(DELTA/filename)!=digest:raise ValueError('Delta content changed: '+filename)
    if not CODE.exists():
        shutil.copytree(BASE/'code/python',CODE,ignore=shutil.ignore_patterns('__pycache__','.venv','.git','runtime','optimized','benchmark_results','.env'))
    evidence=REL/'baseline-evidence'
    if not evidence.exists():
        shutil.copytree(BASE/'query-repair',evidence/'query-repair')
        shutil.copy2(BASE/'code/artifacts/query-verify.json',evidence/'query-verify.json')
        for name in ('FINAL-STATUS.md','final-delivery-status.json'):
            if (BASE/name).exists():shutil.copy2(BASE/name,evidence/name)
    save(REL/'code-snapshot.json',{'created_at':now(),'files':{p.relative_to(CODE).as_posix():sha(p) for p in sorted(CODE.rglob('*')) if p.is_file()}})
    WAREHOUSE.mkdir(parents=True,exist_ok=True)
    base=json.loads((BASE/'data/full/warehouse/_manifest.json').read_text(encoding='utf-8'))
    document=json.loads(json.dumps(base));report={}
    for name,item in manifest['tables'].items():
        phase('prepare',table=name)
        original=BASE/'data/full/warehouse'/f'{name}.parquet'
        target=WAREHOUSE/original.name
        schema=pq.read_schema(original)
        inserted=item['operations']['insert'];updated=item['operations']['update']
        if not inserted and not updated:
            if not target.exists():
                try:os.link(original,target)
                except OSError:shutil.copyfile(original,target)
            if sha(target)!=replay['baseline_sha256'][original.name]:raise ValueError('Unchanged file differs')
        else:
            updates={key(name,r):r for r in pq.read_table(DELTA/'update'/original.name).to_pylist()}
            seen=set();temp=target.with_suffix('.parquet.partial')
            with pq.ParquetWriter(temp,schema,compression='snappy') as writer:
                for batch in pq.ParquetFile(original).iter_batches(batch_size=30000):
                    if updates:
                        rows=batch.to_pylist()
                        for i,row in enumerate(rows):
                            k=key(name,row)
                            if k in updates:rows[i]=updates[k];seen.add(k)
                        writer.write_table(pa.Table.from_pylist(rows,schema=schema))
                    else:writer.write_batch(batch)
                for batch in pq.ParquetFile(DELTA/'insert'/original.name).iter_batches(batch_size=30000):writer.write_batch(batch)
            if seen!=set(updates):raise ValueError('Update key absent from baseline: '+name)
            temp.replace(target)
        actual=pq.ParquetFile(target).metadata.num_rows
        if actual!=item['canonical_after']:raise ValueError('Merged count mismatch: '+name)
        document['tables'][name].update(path=str(target),rows=actual)
        report[name]={'rows':actual,'sha256':sha(target),'inserted':inserted,'updated':updated}
    out=DATA/'full/out';out.mkdir(exist_ok=True)
    target=out/'classification.csv'
    unique=set();counts={}
    with target.open('w',encoding='utf-8-sig',newline='') as f:
        writer=None
        for source in (BASE/'data/full/out/classification.csv',DELTA/'sidecars/classification.csv'):
            with source.open(encoding='utf-8-sig',newline='') as reader:
                data=csv.DictReader(reader)
                if writer is None:writer=csv.DictWriter(f,fieldnames=data.fieldnames);writer.writeheader()
                for row in data:
                    if row['asin'] in unique:raise ValueError('Duplicate classified ASIN')
                    unique.add(row['asin']);counts[row['decision']]=counts.get(row['decision'],0)+1;writer.writerow(row)
    assert len(unique)==207720
    document.update(dataset_version=VERSION,generated_at=now(),base_dataset_version='baseline-20261226',
                    base_manifest_sha256=manifest['base_manifest_sha256'],delta_fingerprint=replay['fingerprint'],
                    merge_policy='Keyed insert/update metadata; original raw review/reviewer IDs and total counts reused')
    save(WAREHOUSE/'_manifest.json',document)
    save(marker,dict(status='passed',dataset_version=VERSION,delta_fingerprint=replay['fingerprint'],
                     manifest_sha256=sha(WAREHOUSE/'_manifest.json'),tables=report,
                     classification=counts,baseline_evidence_preserved=True))
    for file,digest in replay['baseline_sha256'].items():
        if sha(BASE/'data/full/warehouse'/file)!=digest:raise ValueError('Baseline changed during merge')
    RUNTIME.mkdir(exist_ok=True)
    save(RUNTIME/'classification-facts.json',dict(source_sha256=sha(target),total=len(unique),counts=counts))
    phase('prepare','complete',dataset_version=VERSION,classification=counts)


if __name__=='__main__':
    with exclusive(REL/'release.lock'):main()
