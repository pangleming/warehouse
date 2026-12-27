"""Start release A or Web with explicit versioned code/data/evidence paths."""
import argparse,json,os,subprocess,sys
from p4_release import *
from run_service import environment


def service_env():
    env=environment()
    env.update(WAREHOUSE_PROJECT_ROOT=str(REL),WAREHOUSE_DIR=str(WAREHOUSE),
               OPTIMIZED_DIR=str(RUNTIME/'spark-optimized'),
               BENCHMARK_B_DIR=str(RUNTIME/'spark-benchmarks'),GRAPH_EVIDENCE_DIR=str(RUNTIME))
    return env


def main():
    p=argparse.ArgumentParser();p.add_argument('service',choices=['a','web']);args=p.parse_args()
    env=service_env()
    if args.service=='a':
        if json.loads((REL/'a-load-verification.json').read_text(encoding='utf-8'))['status']!='passed':raise ValueError('A load not verified')
        env['PYTHONPATH']=str(CODE/'relational')
        command=[str(ROOT/'relational/.venv/Scripts/python.exe'),'-X','utf8','-m','uvicorn','warehouse.package_api:app','--host','127.0.0.1','--port','8001']
        cwd=CODE/'relational'
    else:
        for name in ('p4-spark-build.json','p4-graph-load.json'):
            if json.loads((RUNTIME/name).read_text(encoding='utf-8'))['status']!='complete':raise ValueError('Engine update incomplete: '+name)
        if not (CODE.parent/'artifacts/query-verify.json').exists():raise ValueError('P4 catalogue regression missing')
        if json.loads((REL/'query-verification.json').read_text(encoding='utf-8'))['status']!='passed':raise ValueError('P4 full catalogue has not passed')
        env['PYTHONPATH']=str(CODE)
        command=[str(ROOT/'etl_project/.venv/Scripts/python.exe'),'-X','utf8',str(CODE/'app/server.py')]
        cwd=REL
    raise SystemExit(subprocess.call(command,cwd=cwd,env=env))


if __name__=='__main__':main()
