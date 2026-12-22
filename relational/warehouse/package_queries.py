"""Registered parameterized queries over the supplied snapshot."""
from .queries import fetch

REGISTRY = {
 'movie_versions':('movie_id',"""SELECT p.product_id,p.page_title,p.edition_format,p.release_date_raw,
    p.metadata_missing,b.match_basis,b.match_confidence,b.supports_bundle
    FROM dw_a_v2.bridge_movie_product b JOIN dw_a_v2.dim_product p ON p.product_id=b.product_id
    WHERE b.movie_id=%s ORDER BY p.product_id LIMIT %s"""),
 'movie_rating':('movie_id',"""SELECT m.movie_id,m.canonical_title,m.is_movie_eligible,
    COUNT(f.logical_review_id) AS logical_review_count,
    COUNT(CASE WHEN f.score_valid THEN 1 END) AS score_count,
    COALESCE(SUM(CASE WHEN f.score_valid THEN f.score END),0) AS score_sum,
    AVG(CASE WHEN f.score_valid THEN f.score END) AS average_score
    FROM dw_a_v2.dim_movie m LEFT JOIN dw_a_v2.fact_review f ON f.movie_id=m.movie_id
    WHERE m.movie_id=%s GROUP BY m.movie_id,m.canonical_title,m.is_movie_eligible LIMIT %s"""),
 'movies_by_year':('none',"""SELECT release_year,COUNT(*) AS movie_count FROM dw_a_v2.dim_movie
    WHERE is_movie_eligible GROUP BY release_year ORDER BY release_year NULLS LAST LIMIT %s"""),
 'movies_by_genre':('genre',"""SELECT m.movie_id,m.canonical_title,m.release_year
    FROM dw_a_v2.dim_movie m JOIN dw_a_v2.bridge_movie_genre g ON g.movie_id=m.movie_id
    WHERE m.is_movie_eligible AND g.genre=%s ORDER BY m.movie_id LIMIT %s"""),
 'person_movies':('person_id',"""SELECT m.movie_id,m.canonical_title,b.role,b.signing_order
    FROM dw_a_v2.dim_movie m JOIN dw_a_v2.bridge_movie_person b ON b.movie_id=m.movie_id
    WHERE m.is_movie_eligible AND b.person_id=%s ORDER BY m.movie_id,b.role LIMIT %s"""),
 'genre_counts':('none',"""SELECT g.genre,COUNT(*) AS movie_count
    FROM dw_a_v2.bridge_movie_genre g JOIN dw_a_v2.dim_movie m ON m.movie_id=g.movie_id
    WHERE m.is_movie_eligible GROUP BY g.genre ORDER BY movie_count DESC,g.genre LIMIT %s"""),
 'review_time_counts':('none',"""SELECT d.year,d.month,COUNT(*) AS logical_review_count
    FROM dw_a_v2.fact_review f JOIN dw_a_v2.dim_date d ON d.date_key=f.date_key
    WHERE f.movie_id IS NOT NULL GROUP BY d.year,d.month ORDER BY d.year,d.month LIMIT %s"""),
 'movie_search':('title',"""SELECT movie_id,canonical_title,release_year,title_type,is_movie_eligible
    FROM dw_a_v2.dim_movie WHERE canonical_title ILIKE %s ORDER BY movie_id LIMIT %s"""),
 'movie_lineage':('movie_id',"""SELECT s.field_name,s.chosen_value,s.reason,s.chosen_assertion_id,
    a.source_record_id,a.extract_rule,r.source_uri,r.snapshot_hash,r.raw_locator,
    CASE WHEN a.assertion_id IS NULL THEN 'missing_assertion'
         WHEN r.source_record_id IS NULL THEN 'missing_source_record' ELSE 'registered' END AS lineage_status
    FROM dw_a_v2.field_selection s LEFT JOIN dw_a_v2.field_assertion a ON a.assertion_id=s.chosen_assertion_id
    LEFT JOIN dw_a_v2.source_record r ON r.source_record_id=a.source_record_id
    WHERE s.entity_type='movie' AND s.entity_id=%s ORDER BY s.field_name,s.selection_id LIMIT %s""")
}


def execute(cursor,qid,params):
    required,sql = REGISTRY[qid]
    value = params.get(required)
    if required != 'none' and not value:
        raise ValueError(f'{required} is required')
    limit = params.get('limit',100)
    if required=='title':
        value = '%'+value+'%'
    args = (limit,) if required=='none' else (value,limit)
    return fetch(cursor,sql,args)
