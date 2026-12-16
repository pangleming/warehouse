"""Check the local HTTP service against values in the loaded graph."""
import json
import os
from pathlib import Path
import pyarrow.parquet as pq
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen

from load_graph import connect, database
from queries import QUERIES


def main():
    with connect() as driver, driver.session(database=database()) as session:
        movie = session.run('MATCH (m:Movie) WHERE m.start_year IS NOT NULL RETURN m{.*} AS row LIMIT 1').single(strict=True)['row']
        director = session.run("MATCH (p:Person)-[:CREDIT {role:'director'}]->(:Movie) RETURN p.canonical_name AS name LIMIT 1").single(strict=True)['name']
        actor = session.run("MATCH (p:Person)-[r:CREDIT]->(:Movie) WHERE r.role IN ['actor','actress'] RETURN p.canonical_name AS name LIMIT 1").single(strict=True)['name']
        review = session.run('MATCH (r:Review) RETURN r.review_id AS id LIMIT 1').single(strict=True)['id']
        genre = session.run('MATCH (g:Genre) RETURN g.name AS name LIMIT 1').single(strict=True)['name']
    year = int(movie['start_year'])
    inputs = dict(movies_by_year={'year':year}, movie_editions={'title':movie['primary_title']},
                  movie_count_by_year={'year':year}, movie_count_by_genre={'genre':genre},
                  series_editions={'prefix':movie['primary_title']},
                  director_movies={'name':director}, actor_movies={'name':actor},
                  director_actor_collaboration={'name':director}, movies_by_genre={'genre':genre},
                  movies_by_review_score={'min_score':3}, actor_pairs={'genre':genre}, actor_triples={'genre':genre},
                  movies_search={'year_from':1900,'year_to':2100,'genre':genre},
                  unmatched_products={}, classification_counts={}, field_lineage={'movie_id':movie['movie_id'],'field':'title'},
                  review_lineage={'review_id':review})
    base = f"http://127.0.0.1:{os.getenv('GRAPH_PORT', '8003')}"
    root = Path(os.getenv('WAREHOUSE_DIR', 'data/full/warehouse'))
    movies = pq.read_table(root / 'movie.parquet', columns=['start_year', 'genres'])
    expected_year = movies['start_year'].to_pylist().count(year)
    expected_genre = sum(genre in {item.strip() for item in (value or '').split(',')}
                         for value in movies['genres'].to_pylist())
    with urlopen(base+'/health', timeout=10) as response:
        assert json.load(response)['status'] == 'ok'
    with urlopen(base+'/queries', timeout=10) as response:
        assert set(json.load(response)['queries']) == set(QUERIES) == set(inputs)
    checked = {}
    for name, params in inputs.items():
        with urlopen(f'{base}/query/{name}?'+urlencode(params), timeout=35) as response:
            result = json.load(response)
            assert result['query'] == name and result['row_count'] == len(result['rows'])
            if name == 'movie_count_by_year':
                assert result['rows'] == [{'year': year, 'movies': expected_year}]
            if name == 'movie_count_by_genre':
                assert result['rows'] == [{'genre': genre, 'movies': expected_genre}]
            checked[name] = result['row_count']
    for path, status in [('/query/movies_by_year?year=abc',400),('/query/movies_by_genre?genre=',400), ('/query/unknown',404)]:
        try:
            urlopen(base+path, timeout=10)
        except HTTPError as error:
            assert error.code == status
        else:
            raise AssertionError(f'Expected HTTP {status}')
    print(json.dumps({'health':'ok','query_rows':checked, 'verified_counts': {str(year):expected_year, genre:expected_genre},'invalid_parameter':400,'unknown_query':404}, indent=2))


if __name__ == '__main__':
    main()
