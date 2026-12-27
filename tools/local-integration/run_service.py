"""Explicit A preparation/load/start and Web start commands for the new version."""
from pathlib import Path
import argparse
import hashlib
import json
import os
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[2]
BASE=ROOT/'outputs/integration/baseline-20261226'
CODE=BASE/'code/python'
A=CODE/'relational'
PACKAGE=BASE/'data/full/warehouse'
DATABASE='movie_baseline_20261226'


def require_package(deep=False):
    path=BASE/'package-validation.json'
    if not path.is_file():
        raise SystemExit('Run package validation after the warehouse is built, before service preparation.')
    report=json.loads(path.read_text(encoding='utf-8'))
    if report.get('status')!='passed' or report.get('dataset_version')!='baseline-20261226':
        raise SystemExit('Package validation did not pass for this version.')
    manifest=PACKAGE/'_manifest.json'
    if not manifest.is_file() or report.get('manifest_sha256')!=hashlib.sha256(manifest.read_bytes()).hexdigest():
        raise SystemExit('Package manifest changed after validation; validate the current package again.')
    if deep and not report.get('deep_primary_key_check'):
        raise SystemExit('Run validate_package.py --deep before loading the database.')


def environment():
    env=dict(os.environ)
    # Reuse credentials without copying them into the delivery/source snapshot.
    env_file=ROOT/'relational/.env'
    if env_file.is_file():
        allowed={'PGHOST','PGPORT','PGDATABASE','LOADER_USER','LOADER_PASSWORD','READER_USER','READER_PASSWORD'}
        for line in env_file.read_text(encoding='utf-8-sig').splitlines():
            if line and not line.startswith('#') and '=' in line:
                key,value=line.split('=',1)
                if key in allowed:
                    env.setdefault(key,value)
    env.update(PYTHONUTF8='1',PYTHONIOENCODING='utf-8',
               WAREHOUSE_PROJECT_ROOT=str(BASE),WAREHOUSE_DIR=str(PACKAGE),
               OPTIMIZED_DIR=str(BASE/'spark-optimized'),PGDATABASE=DATABASE,
               BENCHMARK_B_DIR=str(ROOT/'outputs/integration/local-bc/runtime/spark-benchmarks'),
               GRAPH_EVIDENCE_DIR=str(ROOT/'outputs/integration/local-bc/runtime'))
    return env


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('action',choices=['prepare-a','load-a','start-a','start-web'])
    args=ap.parse_args()
    env=environment()
    if args.action=='prepare-a':
        require_package()
        env['PYTHONPATH']=str(A)
        cmd=[str(ROOT/'etl_project/.venv/Scripts/python.exe'),'-X','utf8','-c',
             'from warehouse.prepare_package import prepare; prepare('+repr(str(PACKAGE))+')']
        cwd=A
    elif args.action=='load-a':
        require_package(deep=True)
        if not (A/'output/package-lock.json').is_file():
            raise SystemExit('Run prepare-a first.')
        env['PYTHONPATH']=str(A)
        cmd=[str(ROOT/'relational/.venv/Scripts/python.exe'),'-X','utf8','-m','warehouse.load_package']
        cwd=A
        print(f'Loading only isolated database {DATABASE}. It must already exist with the loader/reader permissions; old postgres database is not targeted.',flush=True)
    elif args.action=='start-a':
        if not (A/'output/package-load-verification.json').is_file():
            raise SystemExit('No completed A load verification found for this version.')
        env['PYTHONPATH']=str(A)
        cmd=[str(ROOT/'relational/.venv/Scripts/python.exe'),'-X','utf8','-m','uvicorn','warehouse.package_api:app','--host','127.0.0.1','--port','8001']
        cwd=A
    else:
        env['PYTHONPATH']=str(CODE)
        cmd=[str(ROOT/'etl_project/.venv/Scripts/python.exe'),'-X','utf8',str(CODE/'app/server.py')]
        cwd=BASE
    raise SystemExit(subprocess.call(cmd,cwd=cwd,env=env))


if __name__=='__main__':
    main()
