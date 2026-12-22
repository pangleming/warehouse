"""Build explicit allowlist archives; never include local credentials or raw review text."""
import json
import zipfile
from pathlib import Path
from .common import ROOT,sha256,write_json


def archive(path,files):
    for file in files:
        if file.name=='.env' or any(p in ('.venv','runtime','__pycache__','.git') for p in file.relative_to(ROOT).parts):
            raise ValueError('Forbidden delivery member: '+str(file))
    with zipfile.ZipFile(path,'w',zipfile.ZIP_DEFLATED) as out:
        for file in sorted(set(files)):
            out.write(file,'A-relational/'+file.relative_to(ROOT).as_posix())
    return dict(path=path.name,bytes=path.stat().st_size,sha256=sha256(path),files=len(set(files)))


def main():
    destination=ROOT.parent/'releases';destination.mkdir(exist_ok=True)
    handoff=[p for p in (ROOT/'integration').iterdir() if p.is_file() and p.suffix in ('.json','.py','.md')]
    # Source, documentation and fixed verification evidence only.
    full=handoff.copy()
    for directory in ('warehouse','tests','sql','docs','web','config'):
        full.extend(p for p in (ROOT/directory).rglob('*') if p.is_file() and '__pycache__' not in p.parts and p.suffix in ('.py','.sql','.md','.html','.conf'))
    for name in ('START_HERE.md','README.md','compose.yaml','requirements.txt','requirements-lock.txt','pytest.ini','.gitignore'):
        full.append(ROOT/name)
    for name in ('package-lock.json','package-load-verification.json','package-database-verification.json',
                 'advanced-verification.json','advanced-api-verification.json','contract-verification.json',
                 'unit-tests.xml','benchmark-report.md','benchmark.json','benchmark-runs.csv',
                 'benchmark.png','benchmark.svg','benchmark.pdf','optimization-build.json','series-scope-example.json'):
        path=ROOT/'output'/name
        if not path.is_file():raise FileNotFoundError('Required evidence missing: '+name)
        full.append(path)
    full.extend((ROOT/'output/plans').glob('*.txt'))
    report=dict(version='1.0.0',archives=[
        archive(destination/'A-BC-interface-v1.0.0.zip',handoff),
        archive(destination/'A-relational-delivery-v1.0.0.zip',full)],
        excluded=['.env','.venv','runtime','raw Parquet','database files','pilot.json review text'],
        status='A ready for handoff; B/C acceptance pending')
    write_json(destination/'A-delivery-manifest.json',report)
    print(json.dumps(report,indent=2))


if __name__=='__main__':main()
