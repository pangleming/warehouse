"""Independent Python set/count reference from raw source tables (no SQL aggregations)."""
import collections
import itertools
import json
from .common import ROOT,connect,write_json
from .advanced_queries import compile_query


def main():
    conn=connect(True)
    try:
        with conn:
            with conn.cursor() as c:
                c.execute('SELECT movie_id,title_type,genres FROM src_a_v2.movie')
                films={mid for mid,kind,g in c.fetchall() if kind=='movie' and 'Action' in (g or '').split(',')}
                c.execute('SELECT product_id,movie_id,supports_bundle FROM src_a_v2.product_movie')
                mapping=collections.defaultdict(list)
                for pid,mid,bundle in c.fetchall():mapping[pid].append((mid,bundle))
                movie_reviews=collections.Counter()
                c.execute('SELECT product_id FROM src_a_v2.review')
                for (pid,) in c.fetchall():
                    links=mapping[pid]
                    if len(links)==1 and not links[0][1] and links[0][0] in films:
                        movie_reviews[links[0][0]]+=1
                credits=collections.defaultdict(lambda:dict(actors=set(),directors=set()))
                c.execute('SELECT movie_id,person_id,role FROM src_a_v2.movie_person')
                for mid,pid,role in c.fetchall():
                    if mid in films:
                        if role in ('actor','actress'):credits[mid]['actors'].add(pid)
                        elif role=='director':credits[mid]['directors'].add(pid)
                actors=collections.Counter();directed=collections.Counter()
                pairs=collections.defaultdict(lambda:[0,0]);triples=collections.defaultdict(lambda:[0,0])
                for mid,people in credits.items():
                    cast=sorted(people['actors'])
                    actors.update(itertools.combinations(cast,2))
                    directed.update((director,actor) for director in people['directors'] for actor in cast if actor!=director)
                    if movie_reviews[mid]:
                        for size,destination in ((2,pairs),(3,triples)):
                            for ids in itertools.combinations(cast,size):
                                destination[ids][0]+=1;destination[ids][1]+=movie_reviews[mid]
                references={
                    'actor_collaborations':[(*ids,n) for ids,n in sorted(actors.items(),key=lambda x:(-x[1],x[0])) if n>=3][:100],
                    'director_actor_collaborations':[(*ids,n) for ids,n in sorted(directed.items(),key=lambda x:(-x[1],x[0])) if n>=3][:100],
                    'pair':[(*ids,*metrics) for ids,metrics in sorted(pairs.items(),key=lambda x:(-x[1][1],x[0]))][:100],
                    'triple':[(*ids,*metrics) for ids,metrics in sorted(triples.items(),key=lambda x:(-x[1][1],x[0]))][:100]}
                checks=[]
                for name,expected in references.items():
                    qid=name if name in ('actor_collaborations','director_actor_collaborations') else 'actor_combinations'
                    params=dict(genre='Action',limit=100)
                    params.update(dict(min_works=3) if qid!='actor_combinations' else dict(combination_size=2 if name=='pair' else 3,min_reviews=1))
                    for variant in ('baseline','optimized'):
                        sql,args=compile_query(qid,params,variant);c.execute(sql,args)
                        actual=c.fetchall()
                        assert actual==expected,(name,variant,'Python reference mismatch')
                        checks.append(dict(query=name,variant=variant,rows=len(actual),matches_python=True))
                # Partition copy equality: every column and every original row is retained.
                c.execute("SELECT column_name FROM information_schema.columns WHERE table_schema='dw_a_v2' AND table_name='fact_review' ORDER BY ordinal_position")
                columns=','.join(r[0] for r in c.fetchall())
                c.execute(f'SELECT COUNT(*) FROM ((SELECT {columns} FROM dw_a_v2.fact_review EXCEPT SELECT {columns} FROM opt_a_v2.review_partitioned) UNION ALL (SELECT {columns} FROM opt_a_v2.review_partitioned EXCEPT SELECT {columns} FROM dw_a_v2.fact_review)) d')
                assert c.fetchone()[0]==0
        report=dict(status='passed',checks=checks,partition_row_equality=True,
                    reference='Python sets, combinations and counters over raw src_a_v2 rows; Action genre')
        write_json(ROOT/'output/advanced-verification.json',report)
        print(json.dumps(report,indent=2))
    finally:conn.close()


if __name__=='__main__':main()
