VERSION_SQL = """SELECT p.product_id,p.page_title,p.edition_format,p.product_class,
    p.sale_date,b.relation_type FROM dw_a_pilot.bridge_movie_product b
    JOIN dw_a_pilot.dim_product p ON p.product_id=b.product_id
    WHERE b.movie_id=%s ORDER BY p.product_id"""
RATING_SQL = """SELECT m.movie_id,m.canonical_title,
    (SELECT COUNT(*) FROM dw_a_pilot.bridge_movie_product b
     WHERE b.movie_id=m.movie_id AND b.relation_type='single') AS included_product_count,
    COUNT(f.logical_review_id) AS logical_review_count,
    COUNT(CASE WHEN f.score BETWEEN 1 AND 5 THEN 1 END) AS score_count,
    COALESCE(SUM(CASE WHEN f.score BETWEEN 1 AND 5 THEN f.score END),0) AS score_sum,
    AVG(CASE WHEN f.score BETWEEN 1 AND 5 THEN f.score END) AS average_score
    FROM dw_a_pilot.dim_movie m LEFT JOIN dw_a_pilot.fact_review f ON f.movie_id=m.movie_id
    WHERE m.movie_id=%s GROUP BY m.movie_id,m.canonical_title"""
REGISTRY = {"movie_versions": VERSION_SQL, "movie_rating": RATING_SQL}


def fetch(cursor, sql, params):
    cursor.execute(sql, params)
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns,row)) for row in cursor.fetchall()]
