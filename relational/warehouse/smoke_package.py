import json
import math
from decimal import Decimal

import httpx

from .common import ROOT,write_json


def main():
    lock = json.loads((ROOT/'output/package-lock.json').read_text(encoding='utf-8'))
    checks = []
    with httpx.Client(base_url='http://127.0.0.1:8001',trust_env=False,timeout=30) as client:
        health = client.get('/health'); health.raise_for_status()
        info = client.get('/metadata'); info.raise_for_status()
        assert info.json()['fingerprint']==lock['fingerprint']
        def query(qid,params):
            r = client.post('/query',json=dict(query_id=qid,params=params))
            r.raise_for_status()
            checks.append(dict(query_id=qid,params=params,returned_rows=r.json()['returned_rows']))
            return r.json()
        for ref in lock['references']:
            rating = query('movie_rating',dict(movie_id=ref['movie_id']))['rows'][0]
            for field in ('logical_review_count','score_count','score_sum'):
                assert Decimal(str(rating[field]))==Decimal(str(ref[field])),(rating,ref)
            if ref['score_count']:
                assert math.isclose(rating['average_score'],ref['score_sum']/ref['score_count'])
            versions = query('movie_versions',dict(movie_id=ref['movie_id'],limit=1000))
            assert versions['returned_rows']==ref['version_count']
        years = query('movies_by_year',dict(limit=1000))
        assert sum(r['movie_count'] for r in years['rows'])==lock['metadata']['title_type_counts']['movie']
        query('genre_counts',{})
        query('movies_by_genre',dict(genre='Action'))
        query('person_movies',dict(person_id='nm0000001'))
        query('review_time_counts',dict(limit=1000))
        query('movie_search',dict(title='Harry Potter'))
        query('movie_lineage',dict(movie_id=lock['references'][0]['movie_id']))
        assert client.post('/query',json=dict(query_id='movie_rating',params={})).status_code==422
        assert client.post('/query',json=dict(query_id='movie_rating',params=dict(movie_id="' OR 1=1 --"))).status_code==404
        assert client.post('/query',json=dict(query_id='movies_by_year',params=dict(limit=1001))).status_code==422
        assert client.post('/query',json=dict(query_id='movies_by_year',params=dict(genre='ignored'))).status_code==422
    report = dict(status='passed',fingerprint=lock['fingerprint'],checks=checks,reference_movies=len(lock['references']),
                  film_counts_match=True,invalid_parameters_rejected=True,
                  scope='Provided package, including truncated source review sample; no performance claim')
    write_json(ROOT/'output/package-api-verification.json',report)
    print(json.dumps(report,indent=2))


if __name__=='__main__':
    main()
