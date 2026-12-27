"""Read-only, same-snapshot paired Spark/Neo4j experiments with live plans."""
import argparse,hashlib,json,os,platform,statistics,sys,time,traceback,threading,uuid
from datetime import datetime,timezone
from pathlib import Path

CODE=Path('/app/python')
RUNTIME=Path('/runtime')
WAREHOUSE=Path(os.environ.get('WAREHOUSE_DIR','/dataset/full/warehouse'))


def stamp():return datetime.now(timezone.utc).isoformat()


def digest(path):
    value=hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda:f.read(1024*1024),b''):value.update(block)
    return value.hexdigest()


def normalized(value):
    if isinstance(value,float):return round(value,6)
    if isinstance(value,dict):return {k:normalized(v) for k,v in value.items()}
    if isinstance(value,(list,tuple)):return [normalized(v) for v in value]
    return value


def signature(rows):
    # Order independent, with multiplicity retained.
    encoded=sorted(json.dumps(normalized(r),sort_keys=True,ensure_ascii=False,allow_nan=False) for r in rows)
    return hashlib.sha256('\n'.join(encoded).encode()).hexdigest()


def save(path,data):
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_suffix('.json.partial');tmp.write_text(json.dumps(data,ensure_ascii=False,indent=2),encoding='utf-8');tmp.replace(path)


def measure(name,params,sqls,execute,plan,runs,progress=None):
    reference=None;row_count=None;examples=None;samples={mode:[] for mode in sqls}
    def check(rows):
        nonlocal reference,row_count,examples
        sig=signature(rows)
        if reference is None:
            if not rows:raise ValueError('A paired case requires nonempty business results')
            reference=sig;row_count=len(rows);examples=rows[:3]
        if sig!=reference:raise ValueError(f'{name}: baseline and optimized results differ')
    for mode in sqls:
        print(name,mode,'warm-up begin',stamp(),flush=True)
        if progress:progress(dict(case=name,variant=mode,phase='warm-up',started_at=stamp()))
        rows,ms=execute(sqls[mode],params);check(rows)
        print(name,mode,'warm-up complete',round(ms,3),flush=True)
        if progress:progress(dict(case=name,variant=mode,phase='warm-up complete',elapsed_ms=round(ms,3)))
    for iteration in range(runs):
        for mode in (list(sqls) if iteration%2==0 else list(reversed(sqls))):
            if progress:progress(dict(case=name,variant=mode,phase='measurement',iteration=iteration+1,started_at=stamp(),completed_samples=samples))
            rows,ms=execute(sqls[mode],params);check(rows);samples[mode].append(round(ms,3))
            print(name,mode,iteration+1,round(ms,3),flush=True)
    metrics={mode:dict(median_ms=statistics.median(times),min_ms=min(times),max_ms=max(times),runs_ms=times)
             for mode,times in samples.items()}
    plans={mode:plan(sql,params) for mode,sql in sqls.items()}
    return dict(name=name,parameters=params,same_results=True,result_sha256=reference,row_count=row_count,
                sample_rows=examples,baseline=metrics['baseline'],optimized=metrics['optimized'],
                speedup=metrics['baseline']['median_ms']/metrics['optimized']['median_ms'],sql=sqls,plans=plans)


def spark_cases(report,publish,args):
    sys.path.insert(0,str(CODE/'spark'))
    import queries
    from common import get_spark,register_optimized
    spark=get_spark('warehouse-paired-performance')
    try:
        queries.setup(spark,'baseline',warm=False);register_optimized(spark)
        spark.sql('SELECT count(*) FROM movie').collect()
        report['environment'].update(spark=spark.version,master=spark.sparkContext.master,
                                    driver_memory=spark.conf.get('spark.driver.memory'),shuffle_partitions=spark.conf.get('spark.sql.shuffle.partitions'),
                                    spark_local_dirs=os.environ.get('SPARK_LOCAL_DIRS'),
                                    query_module_sha256=digest(CODE/'spark/queries.py'))
        def sql_args(sql,params):return {k:v for k,v in {**queries.DEFAULTS,**params}.items() if ':'+k in sql}
        def execute(sql,params):
            job='paired-'+uuid.uuid4().hex
            spark.sparkContext.setJobGroup(job,'Read-only paired performance measurement',interruptOnCancel=True)
            timeout=threading.Event()
            def cancel():
                timeout.set();spark.sparkContext.cancelJobGroup(job)
            timer=threading.Timer(args.max_query_seconds,cancel);timer.daemon=True;timer.start()
            try:
                start=time.perf_counter();rows=[row.asDict() for row in spark.sql(sql,args=sql_args(sql,params)).collect()]
                if timeout.is_set():raise TimeoutError('Read-only benchmark query exceeded its explicit time budget')
                return rows,(time.perf_counter()-start)*1000
            finally:timer.cancel();spark.sparkContext.setLocalProperty('spark.jobGroup.id',None)
        def plan(sql,params):return spark.sql(sql,args=sql_args(sql,params))._jdf.queryExecution().toString()
        cases=[('movies_by_year',dict(year=2001)),('movies_by_genre',dict(genre='Action')),
               ('versions_by_title',dict(title='Harry Potter')),('movies_by_director',dict(director='Steven Spielberg')),
               ('movie_rating',dict(movie_id='tt0034583',limit=100))]
        for name,params in cases:
            if args.only_names and name not in args.only_names:continue
            if name in args.skip_names:
                report.setdefault('excluded_cases',[]).append(dict(name=name,status='not_run',reason='Explicitly excluded from this experiment scope'));publish();continue
            print('BEGIN',name,flush=True)
            entry=queries.QUERIES[name]
            if not entry['optimized_sql']:raise ValueError('No actual optimized implementation: '+name)
            sqls=dict(baseline=entry['sql'],optimized=entry['optimized_sql'])
            report['pre_execution_plans']={mode:plan(sql,params) for mode,sql in sqls.items()};publish()
            def progress(value):report['progress']=value;publish()
            result=measure(name,params,sqls,execute,plan,args.runs,progress)
            result['environment']=dict(report['environment'])
            report['cases'].append(result);publish()
    finally:spark.stop()


def graph_cases(report,publish,args):
    sys.path.insert(0,str(CODE/'graph_c'))
    from load_graph import connect,database
    from queries import QUERIES
    from query_optimized import SQL
    from neo4j import Query
    with connect() as driver,driver.session(database=database()) as session:
        stats=json.loads((RUNTIME/'query-repair-graph.json').read_text())
        if stats.get('manifest_sha256')!=report['manifest_sha256'] or stats.get('verification',{}).get('status')!='passed':
            raise ValueError('Graph statistics do not match current package')
        report['environment']['neo4j']=session.run('CALL dbms.components() YIELD versions RETURN versions[0] AS version').single()['version']
        def execute(sql,params):
            start=time.perf_counter();rows=session.run(Query(sql,timeout=180),**params).data()
            return rows,(time.perf_counter()-start)*1000
        def profile_tree(p):
            return dict(operator=p['operatorType'],db_hits=p.get('dbHits',0),rows=p.get('rows',0),
                        arguments=p.get('args',{}),children=[profile_tree(c) for c in p.get('children',[])])
        def plan(sql,params):
            result=session.run(Query('PROFILE '+sql,timeout=180),**params);result.data();tree=profile_tree(result.consume().profile)
            def hits(node):return node['db_hits']+sum(hits(c) for c in node['children'])
            return dict(db_hits=hits(tree),tree=tree)
        movie_optimized='''MATCH (m:Movie {movie_id:$movie_id}) RETURN m.movie_id AS movie_id,
            m.q_review_count AS logical_review_count,m.q_score_count AS score_count,
            coalesce(round(m.q_average_score,3),0) AS average_score'''
        cases=[('genre_relationship',dict(genre='Action',limit=100),
                "MATCH(m:Movie) WHERE $genre IN m.genre_list RETURN m.movie_id AS movie_id,m.primary_title AS title ORDER BY title,movie_id LIMIT $limit",QUERIES['movies_by_genre'][0]),
               ('movie_rating',dict(movie_id='tt0034583'),QUERIES['movie_rating'][0],movie_optimized),
               ('review_trend',dict(date_from='1990-01-01',date_to='2030-01-01',limit=100),QUERIES['review_trend'][0],SQL['review_trend'])]
        for name,params,before,after in cases:
            if args.only_names and name not in args.only_names:continue
            if name in args.skip_names:
                report.setdefault('excluded_cases',[]).append(dict(name=name,status='not_run',reason='Explicitly excluded from this experiment scope'));publish();continue
            print('BEGIN',name,flush=True)
            report['cases'].append(measure(name,params,dict(baseline=before,optimized=after),execute,plan,args.runs));publish()


def main():
    p=argparse.ArgumentParser();p.add_argument('engine',choices=['spark','neo4j']);p.add_argument('--runs',type=int,default=3);p.add_argument('--skip',default='');p.add_argument('--only',default='');p.add_argument('--output-name');p.add_argument('--max-query-seconds',type=int,default=900);args=p.parse_args()
    args.skip_names=set(filter(None,args.skip.split(',')))
    args.only_names=set(filter(None,args.only.split(',')))
    if args.runs<3:raise ValueError('At least three timed repetitions per variant required')
    manifest=json.loads((WAREHOUSE/'_manifest.json').read_text())
    filename=args.output_name or f'{args.engine}-paired.json'
    if Path(filename).name!=filename or not filename.endswith('.json'):raise ValueError('Output must be a JSON basename')
    target=RUNTIME/'paired-benchmarks'/filename
    report=dict(status='running',engine=args.engine,started_at=stamp(),manifest_sha256=digest(WAREHOUSE/'_manifest.json'),
                dataset_version=manifest['dataset_version'],table_rows={k:v['rows'] for k,v in manifest['tables'].items()},
                runs_per_variant=args.runs,environment=dict(python=platform.python_version(),os=platform.platform()),
                query_time_limit_seconds=args.max_query_seconds,selected_cases=sorted(args.only_names),
                method='One warm-up per variant, alternating timed order, same session and parameters; no index removal or cache eviction. Every measured result checked as a multiset.',
                timing='Client execute plus collect/fetch; plans collected separately; local shared host, no cross-engine ranking.',
                cost_note='Optimized structures require preprocessing and extra storage; their build cost is excluded from query timing.',cases=[])
    publish=lambda:save(target,report)
    publish()
    try:
        (spark_cases if args.engine=='spark' else graph_cases)(report,publish,args)
        if digest(WAREHOUSE/'_manifest.json')!=report['manifest_sha256']:raise ValueError('Data manifest changed during experiment')
        report.update(status='passed',finished_at=stamp());publish()
    except BaseException:
        report.update(status='failed',finished_at=stamp(),error=traceback.format_exc());publish();raise
    print(args.engine,'paired benchmark',report['status'],len(report['cases']),flush=True)


if __name__=='__main__':main()
