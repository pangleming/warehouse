"""Graph-native aggregate queries. Original Cypher remains available as baseline."""
SQL = {
 'review_trend': 'MATCH (y:ReviewYear) RETURN y.year AS year,y.reviews AS reviews ORDER BY year LIMIT $limit',
 'genre_top_movies': '''MATCH (:Genre {name:$genre})<-[:IN_GENRE]-(m:Movie)
 WHERE m.q_review_count>0 RETURN m.movie_id AS movie_id,m.primary_title AS title,
 m.q_review_count AS reviews ORDER BY reviews DESC,movie_id LIMIT $limit''',
 'top_movies_by_reviews': '''MATCH (m:Movie) WHERE m.q_review_count>0
 RETURN m.movie_id AS movie_id,m.primary_title AS title,m.q_review_count AS reviews,
 round(m.q_average_score,3) AS average_score ORDER BY reviews DESC,movie_id LIMIT $limit''',
 'movies_with_high_score': 'MATCH (m:Movie) WHERE m.q_high_count>0 RETURN count(m) AS movies',
 'movies_by_review_score': '''MATCH (m:Movie) WHERE m.q_average_score >= $min_score
 AND m.q_review_count>0 AND ($genre='' OR $genre IN m.genre_list)
 RETURN m.movie_id AS movie_id,m.primary_title AS title,m.q_review_count AS reviews,
 m.q_average_score AS average_score ORDER BY reviews DESC,movie_id LIMIT $limit''',
 'movie_filters': '''MATCH (m:Movie) WHERE ($genre='' OR $genre IN m.genre_list)
 AND m.q_average_score >= $min_score AND m.q_review_count >= $min_reviews AND m.q_review_count>0
 RETURN m.movie_id AS movie_id,m.primary_title AS title,m.start_year AS year,
 m.q_review_count AS logical_review_count,round(m.q_average_score,3) AS average_score
 ORDER BY logical_review_count DESC,movie_id LIMIT $limit''',
 'reviews_missing_product': '''MATCH (p:Product) WHERE NOT (p)-[:EDITION_OF]->(:Movie)
 WITH CASE WHEN coalesce(p.has_product_metadata,false) THEN 'review_of_unmatched_product'
 ELSE 'review_of_uncrawled_asin' END AS review_scope,
 COUNT { (p)<-[:REVIEWS]-(:Review) } AS n
 WITH review_scope,sum(n) AS logical_review_count WHERE logical_review_count>0
 RETURN review_scope,logical_review_count ORDER BY review_scope''',
}

for size,name in ((2,'actor_pairs'),(3,'actor_triples')):
    loops='UNWIND range(0,size(cast)-2) AS i UNWIND range(i+1,size(cast)-1) AS j'
    if size==3: loops+=' UNWIND range(j+1,size(cast)-1) AS k'
    vars='cast[i] AS a,cast[j] AS b'+(',cast[k] AS c' if size==3 else '')
    # Sort the collected cast by key before enumerating combinations, independent of traversal order.
    group='a,b'+(',c' if size==3 else '')
    cols='a.person_id AS actor_a,b.person_id AS actor_b'+(',c.person_id AS actor_c' if size==3 else '')
    cols+=',a.canonical_name AS name_a,b.canonical_name AS name_b'+(',c.canonical_name AS name_c' if size==3 else '')
    order='actor_a,actor_b'+(',actor_c' if size==3 else '')
    SQL[name]=f'''MATCH (:Genre {{name:$genre}})<-[:IN_GENRE]-(m:Movie)<-[credit:CREDIT]-(p:Person)
      WHERE credit.role IN ['actor','actress']
      WITH DISTINCT m,p ORDER BY p.person_id WITH m,collect(p) AS cast
      {loops} WITH m,{vars}
      WITH {group},count(m) AS movies,sum(coalesce(m.n_reviews,0)) AS reviews
      RETURN {cols},movies,reviews ORDER BY reviews DESC,movies DESC,{order} LIMIT $limit'''

SQL['classification_counts']='MATCH (c:ClassificationCount) RETURN c.decision AS decision,c.pages AS pages ORDER BY decision LIMIT $limit'

SQL['review_trend']="MATCH (d:ReviewDay) WHERE d.day >= $date_from AND d.day < $date_to RETURN toInteger(substring(d.day,0,4)) AS year,sum(d.reviews) AS reviews ORDER BY year LIMIT $limit"
