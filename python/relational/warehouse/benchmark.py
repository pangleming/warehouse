"""Paired, alternating warm-cache experiments; result equality precedes speed claims."""
import csv
import hashlib
import json
import math
import statistics
import time
from datetime import datetime,timezone
from decimal import Decimal

from .common import ROOT,connect,write_json
from .advanced_queries import compile_query

CASES=[
 ('rating_filter','movie_filters',dict(min_reviews=1,min_score=3,limit=1000),['baseline','optimized']),
 ('genre_rating','movie_filters',dict(genre='Action',year_from=1980,year_to=2012,min_reviews=1,limit=1000),['baseline','optimized']),
 ('review_window','review_window',dict(date_from='2011-01-01',date_to='2012-01-01',time_grain='month',limit=1000),['unindexed','baseline','optimized']),
 ('actor_pair','actor_collaborations',dict(genre='Action',min_works=3,limit=100),['baseline','optimized']),
 ('director_actor','director_actor_collaborations',dict(genre='Action',min_works=3,limit=100),['baseline','optimized']),
 ('popular_pair','actor_combinations',dict(genre='Action',combination_size=2,min_reviews=1,limit=100),['baseline','optimized']),
 ('popular_triple','actor_combinations',dict(genre='Action',combination_size=3,min_reviews=1,limit=100),['baseline','optimized'])]


def normalized(value):
    if isinstance(value,(float,Decimal)):
        return round(float(value),8)
    if isinstance(value,(list,tuple)):
        return [normalized(x) for x in value]
    if isinstance(value,dict):
        return {k:normalized(v) for k,v in value.items()}
    return value


def signature(rows):
    return hashlib.sha256(json.dumps(normalized(rows),ensure_ascii=False,sort_keys=True).encode()).hexdigest()


def main():
    conn=connect(True)
    report=dict(started_at_utc=datetime.now(timezone.utc).isoformat(),
                cache='warm; one warm-up per variant; no database or OS cache eviction',
                repetitions=5,measurement='client execute+fetchall; excludes pool acquisition and HTTP serialization',cases=[])
    raw=[]
    plans=ROOT/'output/plans';plans.mkdir(parents=True,exist_ok=True)
    try:
        with conn:
            with conn.cursor() as c:
                c.execute('SET LOCAL statement_timeout=60000')
                c.execute('SELECT version()');report['database_version']=c.fetchone()[0]
                c.execute('SELECT metadata_json FROM dw_a_v2.dataset');report['dataset']=json.loads(c.fetchone()[0])
                settings={}
                for key in ('shared_buffers','max_process_memory','work_mem','query_dop','enable_codegen'):
                    c.execute('SHOW '+key);settings[key]=c.fetchone()[0]
                report['settings']=settings
                for name,qid,params,variants in CASES:
                    print('Benchmark '+name,flush=True)
                    reference=None
                    times={v:[] for v in variants}
                    for v in variants:
                        sql,args=compile_query(qid,params,v)
                        c.execute(sql,args);rows=c.fetchall()
                        sig=signature(rows)
                        if reference is None:reference=sig
                        assert sig==reference,(name,v,'result mismatch')
                    for iteration in range(5):
                        order=variants if iteration%2==0 else list(reversed(variants))
                        for v in order:
                            sql,args=compile_query(qid,params,v)
                            before=time.perf_counter()
                            c.execute(sql,args);rows=c.fetchall()
                            elapsed=(time.perf_counter()-before)*1000
                            assert signature(rows)==reference,(name,v,'unstable results')
                            times[v].append(elapsed)
                            raw.append(dict(case=name,variant=v,iteration=iteration+1,execute_fetch_ms=elapsed))
                    summary={v:dict(median_ms=statistics.median(x),min_ms=min(x),max_ms=max(x),runs_ms=x) for v,x in times.items()}
                    for v in variants:
                        sql,args=compile_query(qid,params,v)
                        c.execute('EXPLAIN (ANALYZE, BUFFERS) '+sql,args)
                        plan='\n'.join(str(row[0]) for row in c.fetchall())
                        (plans/f'{name}-{v}.txt').write_text(plan,encoding='utf-8')
                    report['cases'].append(dict(name=name,query_id=qid,params=params,rows=len(rows),
                        result_sha256=reference,equal_results=True,variants=summary,
                        speedup_baseline_over_optimized=summary['baseline']['median_ms']/summary['optimized']['median_ms']))
                    report['status']='running'
                    write_json(ROOT/'output/benchmark-progress.json',report)
        report['status']='passed'
        write_json(ROOT/'output/benchmark-progress.json',report)
        report['warning']='Measurements apply to the recorded snapshot and warm local run; compare only identical query semantics and dataset scope.'
        write_json(ROOT/'output/benchmark.json',report)
        with (ROOT/'output/benchmark-runs.csv').open('w',encoding='utf-8',newline='') as handle:
            writer=csv.DictWriter(handle,fieldnames=list(raw[0]));writer.writeheader();writer.writerows(raw)
        print(json.dumps([{k:v for k,v in case.items() if k in ('name','rows','speedup_baseline_over_optimized')} for case in report['cases']],indent=2))
    except BaseException as error:
        report.update(status='failed',error_type=type(error).__name__)
        write_json(ROOT/'output/benchmark-progress.json',report)
        raise
    finally:
        conn.close()


if __name__=='__main__':main()
