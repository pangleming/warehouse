"""Parameterized Cypher shared by the HTTP adapter and benchmark."""

QUERIES = {
    'movies_by_year': (
        'MATCH (m:Movie) WHERE m.start_year = $year RETURN m.movie_id AS movie_id, m.primary_title AS title ORDER BY title, movie_id LIMIT $limit',
        {'year': int}),
    'movie_count_by_year': (
        'MATCH (m:Movie {start_year:$year}) RETURN $year AS year,count(m) AS movies',
        {'year': int}),
    'movie_editions': (
        '''MATCH (p:Product)-[e:EDITION_OF]->(m:Movie)
           WHERE m.primary_title = $title
           RETURN m.movie_id AS movie_id, p.product_id AS asin, p.title AS title,
                  p.media_format AS format, e.match_confidence AS confidence
           ORDER BY movie_id, asin LIMIT $limit''', {'title': str}),
    'series_editions': (
        '''MATCH (m:Movie) WHERE m.primary_title STARTS WITH $prefix
           OPTIONAL MATCH (p:Product)-[:EDITION_OF]->(m)
           RETURN m.movie_id AS movie_id,m.primary_title AS title, count(DISTINCT p) AS editions,
                  count(DISTINCT CASE WHEN p.source_record_id <> '' THEN p.source_record_id END) AS traced_pages
           ORDER BY title,movie_id LIMIT $limit''', {'prefix': str}),
    'director_movies': (
        '''MATCH (p:Person {canonical_name:$name})-[:CREDIT {role:'director'}]->(m:Movie)
           RETURN p.person_id AS person_id, m.movie_id AS movie_id, m.primary_title AS title
           ORDER BY title, movie_id, person_id LIMIT $limit''', {'name': str}),
    'actor_movies': (
        '''MATCH (p:Person {canonical_name:$name})-[c:CREDIT]->(m:Movie)
           WHERE c.role IN ['actor','actress']
           RETURN DISTINCT p.person_id AS person_id, m.movie_id AS movie_id, m.primary_title AS title
           ORDER BY title, movie_id, person_id LIMIT $limit''', {'name': str}),
    'director_actor_collaboration': (
        '''MATCH (d:Person {canonical_name:$name})-[:CREDIT {role:'director'}]->(m:Movie)<-[c:CREDIT]-(a:Person)
           WHERE c.role IN ['actor','actress']
           RETURN d.person_id AS director_id, a.person_id AS person_id, a.canonical_name AS name,
                  count(DISTINCT m) AS movies ORDER BY movies DESC, person_id, director_id LIMIT $limit''', {'name': str}),
    'movies_by_genre': (
        '''MATCH (:Genre {name:$genre})<-[:IN_GENRE]-(m:Movie)
           RETURN m.movie_id AS movie_id, m.primary_title AS title ORDER BY title, movie_id LIMIT $limit''', {'genre': str}),
    'movie_count_by_genre': (
        '''MATCH (:Genre {name:$genre})<-[:IN_GENRE]-(m:Movie)
           RETURN $genre AS genre,count(m) AS movies''', {'genre': str}),
    'movies_by_review_score': (
        '''MATCH (m:Movie)<-[:EDITION_OF]-(p:Product)<-[:REVIEWS]-(r:Review)
           WHERE r.score >= $min_score AND ($genre = '' OR $genre IN m.genre_list)
           WITH DISTINCT m,r RETURN m.movie_id AS movie_id,m.primary_title AS title,count(r) AS reviews,
                avg(r.score) AS average_score ORDER BY reviews DESC,movie_id LIMIT $limit''', {'min_score': float, 'genre': str}),
    'actor_pairs': (
        '''MATCH (:Genre {name:$genre})<-[:IN_GENRE]-(m:Movie)<-[ca:CREDIT]-(a:Person),
                 (m)<-[cb:CREDIT]-(b:Person)
           WHERE a.person_id < b.person_id AND ca.role IN ['actor','actress'] AND cb.role IN ['actor','actress']
           WITH DISTINCT a,b,m
           RETURN a.person_id AS actor_a, b.person_id AS actor_b, a.canonical_name AS name_a, b.canonical_name AS name_b,
                  count(m) AS movies,sum(coalesce(m.n_reviews,0)) AS reviews
           ORDER BY reviews DESC,movies DESC,actor_a,actor_b LIMIT $limit''', {'genre': str}),
    'actor_triples': (
        '''MATCH (:Genre {name:$genre})<-[:IN_GENRE]-(m:Movie)<-[ca:CREDIT]-(a:Person),
                 (m)<-[cb:CREDIT]-(b:Person), (m)<-[cc:CREDIT]-(c:Person)
           WHERE a.person_id < b.person_id AND b.person_id < c.person_id
             AND all(credit IN [ca,cb,cc] WHERE credit.role IN ['actor','actress'])
           WITH DISTINCT a,b,c,m
           RETURN a.person_id AS actor_a,b.person_id AS actor_b,c.person_id AS actor_c,
                  a.canonical_name AS name_a,b.canonical_name AS name_b,c.canonical_name AS name_c,
                  count(m) AS movies,sum(coalesce(m.n_reviews,0)) AS reviews
           ORDER BY reviews DESC,movies DESC,actor_a,actor_b,actor_c LIMIT $limit''', {'genre': str}),
    'movies_search': (
        '''MATCH (m:Movie) WHERE m.start_year >= $year_from AND m.start_year <= $year_to AND $genre IN m.genre_list
           RETURN m.movie_id AS movie_id,m.primary_title AS title,m.start_year AS year
           ORDER BY year,title,movie_id LIMIT $limit''', {'year_from': int, 'year_to': int, 'genre': str}),
    'unmatched_products': (
        '''MATCH (p:Product) WHERE p.has_product_metadata = true AND NOT (p)-[:EDITION_OF]->(:Movie)
           OPTIONAL MATCH (p)-[:HAS_DECISION]->(d:Decision)
           RETURN p.product_id AS asin,p.title AS title,collect(DISTINCT d.decision) AS decisions
           ORDER BY asin LIMIT $limit''', {}),
    'classification_counts': (
        '''MATCH (p:Product) WHERE p.has_product_metadata = true
           RETURN coalesce(p.classification, 'unknown') AS decision,count(p) AS products
           ORDER BY decision LIMIT $limit''', {}),
    'field_lineage': (
        '''MATCH (m:Movie {movie_id:$movie_id})-[:HAS_SELECTION]->(s:Selection {field_name:$field})
           OPTIONAL MATCH (s)-[:CHOOSES]->(choice:Assertion)
           OPTIONAL MATCH (m)-[:HAS_ASSERTION]->(a:Assertion {field_name:$field})
           OPTIONAL MATCH (a)-[:FROM_SOURCE]->(src:SourceRecord)
           RETURN s.chosen_value AS value, s.reason AS reason,choice.assertion_id AS chosen,
                  a{.*} AS candidate,src{.*} AS source ORDER BY a.assertion_id LIMIT $limit''', {'movie_id': str,'field': str}),
    'review_lineage': (
        '''MATCH (r:Review {review_id:$review_id}) OPTIONAL MATCH (r)-[:HAS_ORIGIN]->(o:ReviewOrigin)
           OPTIONAL MATCH (r)-[:REVIEWS]->(p:Product) RETURN r.review_id AS review_id,p.product_id AS asin,o{.*} AS origin LIMIT $limit''',
        {'review_id':str}),
    # ---- 补齐统一查询清单（T/M/D/A/R/G/V/C/L 类）新增的查询 ----
    'movie_count_by_year_all': (
        '''MATCH (m:Movie) WHERE m.start_year IS NOT NULL
           RETURN m.start_year AS year, count(m) AS movies ORDER BY year LIMIT $limit''', {}),
    'rating_by_year': (
        '''MATCH (m:Movie) WHERE m.start_year IS NOT NULL AND m.imdb_rating IS NOT NULL
           RETURN m.start_year AS year, count(m) AS movies,
                  round(avg(m.imdb_rating),3) AS average_imdb_rating
           ORDER BY year LIMIT $limit''', {}),
    'review_trend': (
        '''MATCH (r:Review) WHERE r.review_time IS NOT NULL
           WITH date(datetime({epochSeconds: toInteger(r.review_time)})) AS d
           RETURN d.year AS year, count(*) AS reviews ORDER BY year LIMIT $limit''', {}),
    'movie_search_by_title': (
        '''MATCH (m:Movie) WHERE toLower(m.primary_title) CONTAINS toLower($title)
           RETURN m.movie_id AS movie_id, m.primary_title AS title, m.start_year AS year,
                  m.title_type AS title_type
           ORDER BY title, movie_id LIMIT $limit''', {'title': str}),
    'movie_version_count': (
        '''MATCH (m:Movie {movie_id:$movie_id})
           OPTIONAL MATCH (p:Product)-[:EDITION_OF]->(m)
           RETURN m.movie_id AS movie_id, count(DISTINCT p) AS versions''', {'movie_id': str}),
    'movie_rating': (
        '''MATCH (m:Movie {movie_id:$movie_id})
           OPTIONAL MATCH (r:Review)-[:REVIEWS]->(:Product)-[:EDITION_OF]->(m)
           RETURN m.movie_id AS movie_id, count(DISTINCT r) AS logical_review_count,
                  count(r.score) AS score_count,
                  coalesce(round(avg(r.score),3),0) AS average_score''',
        {'movie_id': str}),
    'movie_people_count': (
        '''MATCH (m:Movie {movie_id:$movie_id}) OPTIONAL MATCH (p:Person)-[c:CREDIT]->(m)
           RETURN m.movie_id AS movie_id,
                  count(DISTINCT CASE WHEN c.role IN ['actor','actress'] THEN p END) AS actor_count,
                  count(DISTINCT CASE WHEN c.role = 'director' THEN p END) AS director_count''',
        {'movie_id': str}),
    'movie_people': (
        '''MATCH (p:Person)-[c:CREDIT]->(m:Movie {movie_id:$movie_id})
           WHERE c.role IN ['director','actor','actress']
           RETURN p.person_id AS person_id, p.canonical_name AS name, c.role AS role,
                  c.signing_order AS signing_order
           ORDER BY CASE WHEN c.role = 'director' THEN 0 ELSE 1 END, signing_order, person_id
           LIMIT $limit''', {'movie_id': str}),
    'movie_profile': (
        '''MATCH (m:Movie {movie_id:$movie_id}) OPTIONAL MATCH (p:Product)-[:EDITION_OF]->(m)
           RETURN m.movie_id AS movie_id, m.primary_title AS title, m.original_title AS original_title,
                  m.start_year AS year, m.runtime_minutes AS runtime_minutes,
                  m.title_type AS title_type, m.imdb_rating AS imdb_rating, m.genres AS genres,
                  count(DISTINCT p) AS version_count''', {'movie_id': str}),
    'person_avg_rating': (
        '''MATCH (p:Person {canonical_name:$name})-[:CREDIT]->(m:Movie)
           WHERE m.imdb_rating IS NOT NULL
           RETURN p.person_id AS person_id, count(DISTINCT m) AS movies,
                  round(avg(m.imdb_rating),3) AS average_imdb_rating''', {'name': str}),
    'top_directors': (
        '''MATCH (p:Person)-[:CREDIT {role:'director'}]->(m:Movie)
           RETURN p.person_id AS person_id, p.canonical_name AS name, count(DISTINCT m) AS movies
           ORDER BY movies DESC, person_id LIMIT $limit''', {}),
    'top_actors': (
        '''MATCH (p:Person)-[c:CREDIT]->(m:Movie) WHERE c.role IN ['actor','actress']
           RETURN p.person_id AS person_id, p.canonical_name AS name, count(DISTINCT m) AS movies
           ORDER BY movies DESC, person_id LIMIT $limit''', {}),
    'person_genres': (
        '''MATCH (p:Person {canonical_name:$name})-[:CREDIT]->(m:Movie)-[:IN_GENRE]->(g:Genre)
           RETURN g.name AS genre, count(DISTINCT m) AS movies
           ORDER BY movies DESC, genre LIMIT $limit''', {'name': str}),
    'person_directors': (
        '''MATCH (p:Person {canonical_name:$name})-[a:CREDIT]->(m:Movie)
               <-[:CREDIT {role:'director'}]-(d:Person)
           WHERE a.role IN ['actor','actress']
           RETURN d.person_id AS director_id, d.canonical_name AS name, count(DISTINCT m) AS movies
           ORDER BY movies DESC, director_id LIMIT $limit''', {'name': str}),
    'actor_pairs_all': (
        '''MATCH (a:Person)-[ca:CREDIT]->(m:Movie)<-[cb:CREDIT]-(b:Person)
           WHERE ca.role IN ['actor','actress'] AND cb.role IN ['actor','actress']
             AND a.person_id < b.person_id
           WITH a, b, count(DISTINCT m) AS movies
           RETURN a.person_id AS actor_a, b.person_id AS actor_b, a.canonical_name AS name_a,
                  b.canonical_name AS name_b, movies
           ORDER BY movies DESC, actor_a, actor_b LIMIT $limit''', {}),
    'director_actor_pairs_all': (
        '''MATCH (d:Person)-[:CREDIT {role:'director'}]->(m:Movie)<-[ca:CREDIT]-(a:Person)
           WHERE ca.role IN ['actor','actress']
           WITH d, a, count(DISTINCT m) AS movies
           RETURN d.person_id AS director_id, d.canonical_name AS director,
                  a.person_id AS actor_id, a.canonical_name AS actor, movies
           ORDER BY movies DESC, director_id, actor_id LIMIT $limit''', {}),
    'pair_movies': (
        '''MATCH (p1:Person {canonical_name:$name})-[a:CREDIT]->(m:Movie)<-[b:CREDIT]-(p2:Person {canonical_name:$name2})
           WHERE a.role IN ['actor','actress'] AND b.role IN ['actor','actress']
           RETURN DISTINCT m.movie_id AS movie_id, m.primary_title AS title, m.start_year AS year
           ORDER BY year, title, movie_id LIMIT $limit''', {'name': str, 'name2': str}),
    'director_actor_movies': (
        '''MATCH (d:Person {canonical_name:$director})-[:CREDIT {role:'director'}]->(m:Movie)<-[a:CREDIT]-(p:Person {canonical_name:$actor})
           WHERE a.role IN ['actor','actress']
           RETURN DISTINCT m.movie_id AS movie_id, m.primary_title AS title, m.start_year AS year
           ORDER BY year, title, movie_id LIMIT $limit''', {'director': str, 'actor': str}),
    'genre_counts': (
        '''MATCH (g:Genre)<-[:IN_GENRE]-(m:Movie)
           RETURN g.name AS genre, count(DISTINCT m) AS movie_count
           ORDER BY movie_count DESC, genre LIMIT $limit''', {}),
    'genre_stats': (
        '''MATCH (g:Genre)<-[:IN_GENRE]-(m:Movie)
           RETURN g.name AS genre, count(DISTINCT m) AS movie_count,
                  round(avg(m.imdb_rating),3) AS average_imdb_rating,
                  round(avg(m.runtime_minutes),1) AS average_runtime_minutes
           ORDER BY movie_count DESC, genre LIMIT $limit''', {}),
    'genre_top_movies': (
        '''MATCH (:Genre {name:$genre})<-[:IN_GENRE]-(m:Movie)<-[:EDITION_OF]-(:Product)<-[:REVIEWS]-(r:Review)
           RETURN m.movie_id AS movie_id, m.primary_title AS title, count(DISTINCT r) AS reviews
           ORDER BY reviews DESC, movie_id LIMIT $limit''', {'genre': str}),
    'genre_top_rated': (
        '''MATCH (:Genre {name:$genre})<-[:IN_GENRE]-(m:Movie) WHERE m.imdb_rating IS NOT NULL
           RETURN m.movie_id AS movie_id, m.primary_title AS title, m.start_year AS year,
                  m.imdb_rating AS imdb_rating
           ORDER BY imdb_rating DESC, movie_id LIMIT $limit''', {'genre': str}),
    'top_movies_by_reviews': (
        '''MATCH (r:Review)-[:REVIEWS]->(:Product)-[:EDITION_OF]->(m:Movie)
           RETURN m.movie_id AS movie_id, m.primary_title AS title, count(DISTINCT r) AS reviews,
                  round(avg(r.score),3) AS average_score
           ORDER BY reviews DESC, movie_id LIMIT $limit''', {}),
    'movies_with_high_score': (
        '''MATCH (r:Review)-[:REVIEWS]->(:Product)-[:EDITION_OF]->(m:Movie)
           WHERE r.score >= 4 RETURN count(DISTINCT m) AS movies''', {}),
    'movie_filters': (
        '''MATCH (m:Movie)<-[:EDITION_OF]-(:Product)<-[:REVIEWS]-(r:Review)
           WHERE ($genre = '' OR $genre IN m.genre_list) AND r.score >= $min_score
           WITH m, count(DISTINCT r) AS reviews, avg(r.score) AS average_score
           WHERE reviews >= $min_reviews
           RETURN m.movie_id AS movie_id, m.primary_title AS title, m.start_year AS year,
                  reviews AS logical_review_count, round(average_score,3) AS average_score
           ORDER BY logical_review_count DESC, movie_id LIMIT $limit''',
        {'genre': str, 'min_score': float, 'min_reviews': int}),
    'director_genre_movies': (
        '''MATCH (d:Person {canonical_name:$name})-[:CREDIT {role:'director'}]->(m:Movie)-[:IN_GENRE]->(:Genre {name:$genre})
           RETURN m.movie_id AS movie_id, m.primary_title AS title, m.start_year AS year,
                  m.imdb_rating AS imdb_rating
           ORDER BY year, title, movie_id LIMIT $limit''', {'name': str, 'genre': str}),
    'reviews_missing_product': (
        '''MATCH (r:Review)-[:REVIEWS]->(p:Product)
           WHERE NOT (p)-[:EDITION_OF]->(:Movie)
           RETURN CASE WHEN coalesce(p.has_product_metadata,false)
                       THEN 'review_of_unmatched_product'
                       ELSE 'review_of_uncrawled_asin' END AS review_scope,
                  count(DISTINCT r) AS logical_review_count
           ORDER BY review_scope''', {}),
    'movie_pages': (
        '''MATCH (m:Movie {movie_id:$movie_id})<-[e:EDITION_OF]-(p:Product)
           OPTIONAL MATCH (p)-[:FROM_SOURCE]->(s:SourceRecord)
           RETURN p.product_id AS asin, p.title AS title, p.media_format AS media_format,
                  e.match_confidence AS match_confidence, e.match_basis AS match_basis,
                  s.source_uri AS source_uri, s.snapshot_hash AS snapshot_hash, s.fetched_at AS fetched_at
           ORDER BY asin LIMIT $limit''', {'movie_id': str}),
    'franchise_pages': (
        '''MATCH (m:Movie) WHERE m.primary_title STARTS WITH $prefix
           OPTIONAL MATCH (p:Product)-[:EDITION_OF]->(m)
           OPTIONAL MATCH (p)-[:FROM_SOURCE]->(s:SourceRecord)
           RETURN m.movie_id AS movie_id, m.primary_title AS title,
                  count(DISTINCT p) AS editions, count(DISTINCT s) AS traced_pages
           ORDER BY title, movie_id LIMIT $limit''', {'prefix': str}),
}

# 可选参数默认值：缺失时用这里的值，而不是直接报错。
# COMMON_COMPARISON_V1
QUERIES.update({'compare_years':("MATCH (m:Movie) WHERE m.title_type='movie' AND m.start_year IS NOT NULL RETURN m.start_year AS year,count(m) AS movies ORDER BY year LIMIT $limit",{}),'compare_year_count':("MATCH (m:Movie) WHERE m.title_type='movie' AND m.start_year=$year RETURN min(m.start_year) AS year,count(m) AS movies",{'year':int}),'compare_genres':("MATCH (m:Movie)-[:IN_GENRE]->(g:Genre) WHERE m.title_type='movie' RETURN g.name AS genre,count(*) AS movies ORDER BY movies DESC,genre LIMIT $limit",{}),'compare_genre_count':("MATCH (m:Movie)-[:IN_GENRE]->(g:Genre) WHERE m.title_type='movie' AND g.name=$genre RETURN min(g.name) AS genre,count(*) AS movies",{'genre':str})})
QUERIES['review_trend']=(QUERIES['review_trend'][0].replace('RETURN d.year', 'WHERE d >= date($date_from) AND d < date($date_to) RETURN d.year'),{'date_from':str,'date_to':str})


for _key in ('compare_genres','compare_genre_count'):
    _sql,_params=QUERIES[_key]
    QUERIES[_key]=(_sql.replace("WHERE m.title_type='movie'", "WHERE m.title_type='movie' AND g.name =~ '[A-Za-z].*'"),_params)

DEFAULTS = {
    'review_trend': {'date_from':'1900-01-01','date_to':'2200-01-01'},
    'movies_by_review_score': {'genre': ''},
    'movie_filters': {'genre': '', 'min_score': 1.0, 'min_reviews': 1},
}


def parameters(name, supplied):
    _, spec = QUERIES[name]
    allowed = set(spec) | {'limit'}
    if set(supplied) - allowed:
        raise ValueError('Unknown query parameter')
    defaults = DEFAULTS.get(name, {})
    result = {}
    for key, cast in spec.items():
        if key not in supplied:
            if key not in defaults:
                raise ValueError(f'Missing parameter {key}')
            result[key] = cast(defaults[key])
            continue
        raw = supplied.get(key, '')
        value = cast(raw)
        optional = key in defaults
        if isinstance(value, str) and (len(value) > 256 or (not value.strip() and not optional)):
            raise ValueError(f'{key} must contain 1 to 256 characters')
        if key == 'min_score' and not 1 <= value <= 5:
            raise ValueError('min_score must be in [1,5]')
        result[key] = value
    if name == 'movies_search' and result['year_from'] > result['year_to']:
        raise ValueError('year_from must not exceed year_to')
    result['limit'] = int(supplied.get('limit', 30))
    if not 1 <= result['limit'] <= 500:
        raise ValueError('limit must be in [1,500]')
    return result
