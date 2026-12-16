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
           OPTIONAL MATCH (m)<-[:EDITION_OF]-(:Product)<-[:REVIEWS]-(r:Review)
           RETURN a.person_id AS actor_a, b.person_id AS actor_b, a.canonical_name AS name_a, b.canonical_name AS name_b,
                  count(DISTINCT m) AS movies,count(DISTINCT r) AS reviews
           ORDER BY reviews DESC,movies DESC,actor_a,actor_b LIMIT $limit''', {'genre': str}),
    'actor_triples': (
        '''MATCH (:Genre {name:$genre})<-[:IN_GENRE]-(m:Movie)<-[ca:CREDIT]-(a:Person),
                 (m)<-[cb:CREDIT]-(b:Person), (m)<-[cc:CREDIT]-(c:Person)
           WHERE a.person_id < b.person_id AND b.person_id < c.person_id
             AND all(credit IN [ca,cb,cc] WHERE credit.role IN ['actor','actress'])
           WITH DISTINCT a,b,c,m
           OPTIONAL MATCH (m)<-[:EDITION_OF]-(:Product)<-[:REVIEWS]-(r:Review)
           RETURN a.person_id AS actor_a,b.person_id AS actor_b,c.person_id AS actor_c,
                  a.canonical_name AS name_a,b.canonical_name AS name_b,c.canonical_name AS name_c,
                  count(DISTINCT m) AS movies,count(DISTINCT r) AS reviews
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
}


def parameters(name, supplied):
    _, spec = QUERIES[name]
    allowed = set(spec) | {'limit'}
    if set(supplied) - allowed:
        raise ValueError('Unknown query parameter')
    result = {}
    for key, cast in spec.items():
        optional = name == 'movies_by_review_score' and key == 'genre'
        if key not in supplied and not optional:
            raise ValueError(f'Missing parameter {key}')
        raw = supplied.get(key, '')
        value = cast(raw)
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
