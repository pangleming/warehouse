"""Regression: editions dedup, distinct texts with identical projected keys, null scores."""
from common import get_spark
import queries

def main():
    spark=get_spark('query-repair-regression')
    def view(name,rows,schema):spark.createDataFrame(rows,schema).createOrReplaceTempView(name)
    view('movie',[('m1','One',2000,'Action'),('m2','Two',2001,'Drama')],
         'movie_id string,primary_title string,start_year int,genres string')
    view('product_movie',[('p1','m1'),('p2','m1'),('p3','m2')],'product_id string,movie_id string')
    view('review',[('p1','u1',1000,4.0,'same','text A'),('p2','u1',1000,4.0,'same','text A'),
                   ('p1','u1',1000,4.0,'same','text B'),('p1','u2',2000,2.0,'low','text C'),
                   ('p3','u3',3000,None,'empty','text D')],
         'product_id string,reviewer_id string,review_time long,score double,summary string,review_text string')
    spark.sql('WITH '+queries.CTE['rev']+' SELECT movie_id,reviewer_id,review_time,score FROM rev').createOrReplaceTempView('fact_review')
    assert spark.table('fact_review').count()==4
    spark.sql('''SELECT m.*,split(genres,',') AS genre_list,s.n_reviews,s.mean_score FROM movie m JOIN
        (SELECT movie_id,count(*) AS n_reviews,avg(score) AS mean_score FROM fact_review GROUP BY movie_id) s
        ON s.movie_id=m.movie_id''').createOrReplaceTempView('dim_movie')
    cases=[('review_trend',{}),('movie_rating',{'movie_id':'m1'}),('movie_rating',{'movie_id':'m2'}),
           ('genre_top_movies',{'genre':'Action'}),('top_movies_by_reviews',{}),
           ('movies_high_score',{}),('movie_filters',{'genre':'Action','min_reviews':1,'min_score':3.0})]
    for name,params in cases:
        a=queries.run(spark,name,'baseline',**params)['rows']
        b=queries.run(spark,name,'optimized',**params)['rows']
        assert a==b,(name,a,b)
        print(name,'same_results',a,flush=True)
    assert queries.run(spark,'movie_rating','optimized',movie_id='m1')['rows'][0]['logical_review_count']==3
    spark.stop()
    print('PASS: cross-edition dedup and projected multiplicity preserved',flush=True)

if __name__=='__main__':main()
