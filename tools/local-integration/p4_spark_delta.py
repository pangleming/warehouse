"""Container worker: rebuild only affected review groups, refresh dependent aggregates."""
import json,os,sys,time
from pathlib import Path
sys.path.insert(0,'/app/python/spark')
import queries,optimize
from common import get_spark,OPTIMIZED
from pyspark.sql import functions as F

OUT=Path('/runtime/p4-spark-build.json')


def main():
    manifest=Path(os.environ['WAREHOUSE_DIR'])/'_manifest.json'
    import hashlib
    fingerprint=hashlib.sha256(manifest.read_bytes()).hexdigest()
    if OUT.exists():
        saved=json.loads(OUT.read_text())
        if saved['manifest_sha256']!=fingerprint:raise ValueError('Different Spark build inputs')
        if saved['status']=='complete':print('Reusing complete P4 optimized tables');return
    spark=get_spark('p4-incremental-optimized')
    queries.setup(spark,'baseline',warm=False)
    spark.conf.set('spark.sql.sources.partitionColumnTypeInference.enabled','false')
    os.makedirs(OPTIMIZED,exist_ok=True)
    state=dict(status='building',manifest_sha256=fingerprint,tables=[])
    def save():OUT.write_text(json.dumps(state,indent=2))
    affected=spark.read.parquet('/delta/movie.parquet').select('movie_id').distinct()
    pm=spark.table('product_movie').join(F.broadcast(affected),'movie_id','inner').select('product_id','movie_id').distinct()
    pm.createOrReplaceTempView('delta_pm')
    sql='''SELECT DISTINCT pm.movie_id,r.reviewer_id,r.review_time,r.score,r.summary,r.review_text
           FROM review r JOIN delta_pm pm ON pm.product_id=r.product_id'''
    spark.sql(sql).createOrReplaceTempView('delta_dedup')
    new=spark.sql("SELECT movie_id,reviewer_id,review_time,score,sentiment(concat_ws('. ',summary,review_text)) AS sentiment FROM delta_dedup")
    old=spark.read.parquet('/baseline-runtime/spark-optimized/fact_review')
    unaffected=old.join(F.broadcast(affected),'movie_id','left_anti').select(*old.columns)
    path=os.path.join(OPTIMIZED,'fact_review')
    unaffected.unionByName(new).repartition(8,'movie_id').sortWithinPartitions('movie_id').write.mode('overwrite').parquet(path)
    fact=spark.read.parquet(path);fact.createOrReplaceTempView('fact_review')
    expected_old=unaffected.count()
    expected_new=fact.join(F.broadcast(affected),'movie_id').count()
    total=fact.count()
    assert total==expected_old+expected_new
    state.update(affected_movies=affected.count(),unchanged_review_rows=expected_old,
                 affected_deduplicated_review_rows=expected_new,fact_review_rows=total)
    state['tables'].append(dict(table='fact_review',rows=total));save()
    print('P4 fact_review',total,'affected',expected_new,flush=True)
    for name,spec in optimize.definitions().items():
        if name=='fact_review':continue
        print('building dependent aggregate',name,flush=True)
        item=optimize.build_table(spark,name,spec,OPTIMIZED)
        state['tables'].append(item);save();print(item,flush=True)
    count=spark.sql('SELECT count(*) AS n,sum(n_reviews) AS reviews FROM dim_movie').first()
    assert count['n']==50129 and count['reviews']==total
    state.update(status='complete',dim_movie_reviews_reconciled=True);save()
    spark.stop()


if __name__=='__main__':main()
