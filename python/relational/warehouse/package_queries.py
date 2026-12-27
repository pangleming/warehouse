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
    WHERE s.entity_type='movie' AND s.entity_id=%s ORDER BY s.field_name,s.selection_id LIMIT %s"""),
 # 页面级溯源：一部电影被合并了哪些 ASIN 版本页、每个版本页背后的网页快照
 'movie_pages':('movie_id',"""SELECT p.product_id AS asin,p.page_title AS title,p.edition_format AS media_format,
    b.match_confidence,b.match_basis,s.source_uri,s.snapshot_hash,s.fetched_at,
    CASE WHEN s.source_record_id IS NULL THEN 'missing_source_record' ELSE 'registered' END AS lineage_status
    FROM dw_a_v2.bridge_movie_product b JOIN dw_a_v2.dim_product p ON p.product_id=b.product_id
    LEFT JOIN dw_a_v2.source_record s ON s.source_record_id=p.source_record_id
    WHERE b.movie_id=%s ORDER BY p.product_id LIMIT %s"""),
 # ---- 以下为补齐统一查询清单（T/M/D/A/G/V/L 类）新增的查询，全部单参数 + limit ----
 'movie_year_count':('year',"""SELECT release_year,COUNT(*) AS movie_count FROM dw_a_v2.dim_movie
    WHERE is_movie_eligible AND release_year=%s GROUP BY release_year LIMIT %s"""),
 'movie_year_list':('year',"""SELECT movie_id,canonical_title,release_year FROM dw_a_v2.dim_movie
    WHERE is_movie_eligible AND release_year=%s ORDER BY canonical_title,movie_id LIMIT %s"""),
 'rating_by_year':('none',"""SELECT release_year,COUNT(*) AS movie_count,
    ROUND(AVG(imdb_rating)::numeric,3) AS average_imdb_rating FROM dw_a_v2.dim_movie
    WHERE is_movie_eligible AND imdb_rating IS NOT NULL GROUP BY release_year
    ORDER BY release_year NULLS LAST LIMIT %s"""),
 'movie_profile':('movie_id',"""SELECT m.movie_id,m.canonical_title,m.original_title,m.release_year,
    m.runtime_minutes,m.title_type,m.imdb_rating,
    (SELECT string_agg(g.genre,',' ORDER BY g.genre) FROM dw_a_v2.bridge_movie_genre g
      WHERE g.movie_id=m.movie_id) AS genres,
    (SELECT COUNT(*) FROM dw_a_v2.bridge_movie_product b WHERE b.movie_id=m.movie_id) AS version_count
    FROM dw_a_v2.dim_movie m WHERE m.movie_id=%s LIMIT %s"""),
 'movie_people':('movie_id',"""SELECT b.person_id,p.canonical_name,b.role,b.signing_order
    FROM dw_a_v2.bridge_movie_person b JOIN dw_a_v2.dim_person p ON p.person_id=b.person_id
    WHERE b.movie_id=%s AND b.role IN ('director','actor','actress')
    ORDER BY CASE WHEN b.role='director' THEN 0 ELSE 1 END,b.signing_order,b.person_id LIMIT %s"""),
 'movie_people_count':('movie_id',"""SELECT movie_id,
    COUNT(DISTINCT CASE WHEN role IN ('actor','actress') THEN person_id END) AS actor_count,
    COUNT(DISTINCT CASE WHEN role='director' THEN person_id END) AS director_count
    FROM dw_a_v2.bridge_movie_person WHERE movie_id=%s GROUP BY movie_id LIMIT %s"""),
 'person_avg_rating':('person_id',"""SELECT b.person_id,COUNT(DISTINCT m.movie_id) AS movie_count,
    ROUND(AVG(m.imdb_rating)::numeric,3) AS average_imdb_rating
    FROM dw_a_v2.bridge_movie_person b JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id
    WHERE b.person_id=%s AND m.is_movie_eligible AND m.imdb_rating IS NOT NULL
    GROUP BY b.person_id LIMIT %s"""),
 'top_directors':('none',"""SELECT b.person_id,p.canonical_name,COUNT(DISTINCT b.movie_id) AS movie_count
    FROM dw_a_v2.bridge_movie_person b JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id
    JOIN dw_a_v2.dim_person p ON p.person_id=b.person_id
    WHERE m.is_movie_eligible AND b.role='director' GROUP BY b.person_id,p.canonical_name
    ORDER BY movie_count DESC,b.person_id LIMIT %s"""),
 'top_actors':('none',"""SELECT b.person_id,p.canonical_name,COUNT(DISTINCT b.movie_id) AS movie_count
    FROM dw_a_v2.bridge_movie_person b JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id
    JOIN dw_a_v2.dim_person p ON p.person_id=b.person_id
    WHERE m.is_movie_eligible AND b.role IN ('actor','actress') GROUP BY b.person_id,p.canonical_name
    ORDER BY movie_count DESC,b.person_id LIMIT %s"""),
 'person_genres':('person_id',"""SELECT g.genre,COUNT(DISTINCT m.movie_id) AS movie_count
    FROM dw_a_v2.bridge_movie_person b JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id
    JOIN dw_a_v2.bridge_movie_genre g ON g.movie_id=m.movie_id
    WHERE b.person_id=%s AND m.is_movie_eligible AND b.role IN ('actor','actress','director')
    GROUP BY g.genre ORDER BY movie_count DESC,g.genre LIMIT %s"""),
 'person_directors':('person_id',"""SELECT d.person_id AS director_id,p.canonical_name,
    COUNT(DISTINCT d.movie_id) AS movie_count
    FROM dw_a_v2.bridge_movie_person d JOIN dw_a_v2.bridge_movie_person a ON a.movie_id=d.movie_id
    JOIN dw_a_v2.dim_movie m ON m.movie_id=d.movie_id
    JOIN dw_a_v2.dim_person p ON p.person_id=d.person_id
    WHERE d.role='director' AND a.person_id=%s AND a.role IN ('actor','actress') AND m.is_movie_eligible
    GROUP BY d.person_id,p.canonical_name ORDER BY movie_count DESC,d.person_id LIMIT %s"""),
 'genre_count':('genre',"""SELECT g.genre,COUNT(*) AS movie_count FROM dw_a_v2.bridge_movie_genre g
    JOIN dw_a_v2.dim_movie m ON m.movie_id=g.movie_id
    WHERE m.is_movie_eligible AND g.genre=%s GROUP BY g.genre LIMIT %s"""),
 'genre_stats':('none',"""SELECT g.genre,COUNT(DISTINCT m.movie_id) AS movie_count,
    ROUND(AVG(m.imdb_rating)::numeric,3) AS average_imdb_rating,
    ROUND(AVG(m.runtime_minutes)::numeric,1) AS average_runtime_minutes
    FROM dw_a_v2.bridge_movie_genre g JOIN dw_a_v2.dim_movie m ON m.movie_id=g.movie_id
    WHERE m.is_movie_eligible GROUP BY g.genre ORDER BY movie_count DESC,g.genre LIMIT %s"""),
 'genre_top_movies':('genre',"""SELECT m.movie_id,m.canonical_title,m.release_year,
    COUNT(f.logical_review_id) AS logical_review_count,
    AVG(CASE WHEN f.score_valid THEN f.score END) AS average_score
    FROM dw_a_v2.dim_movie m JOIN dw_a_v2.bridge_movie_genre g ON g.movie_id=m.movie_id
    LEFT JOIN dw_a_v2.fact_review f ON f.movie_id=m.movie_id
    WHERE m.is_movie_eligible AND g.genre=%s
    GROUP BY m.movie_id,m.canonical_title,m.release_year
    ORDER BY logical_review_count DESC,m.movie_id LIMIT %s"""),
 'genre_top_rated':('genre',"""SELECT m.movie_id,m.canonical_title,m.release_year,m.imdb_rating
    FROM dw_a_v2.dim_movie m JOIN dw_a_v2.bridge_movie_genre g ON g.movie_id=m.movie_id
    WHERE m.is_movie_eligible AND g.genre=%s AND m.imdb_rating IS NOT NULL
    ORDER BY m.imdb_rating DESC,m.movie_id LIMIT %s"""),
 'reviews_without_movie':('none',"""SELECT CASE WHEN f.movie_id IS NULL THEN 'review_of_unmapped_product'
    ELSE 'mapped_to_movie' END AS review_scope,COUNT(*) AS logical_review_count
    FROM dw_a_v2.fact_review f GROUP BY 1 ORDER BY review_scope LIMIT %s"""),
 'review_origin':('review_id',"""SELECT m.logical_review_id,m.raw_review_id,m.product_id,m.reviewer_id,
    m.match_evidence FROM dw_a_v2.review_source_map m WHERE m.logical_review_id=%s LIMIT %s"""),
 'director_partners':('person_id',"""SELECT a.person_id AS actor_id,p.canonical_name,
    COUNT(DISTINCT d.movie_id) AS movie_count
    FROM dw_a_v2.bridge_movie_person d JOIN dw_a_v2.bridge_movie_person a ON a.movie_id=d.movie_id
    JOIN dw_a_v2.dim_movie m ON m.movie_id=d.movie_id
    JOIN dw_a_v2.dim_person p ON p.person_id=a.person_id
    WHERE d.role='director' AND d.person_id=%s AND a.role IN ('actor','actress') AND m.is_movie_eligible
    GROUP BY a.person_id,p.canonical_name ORDER BY movie_count DESC,a.person_id LIMIT %s""")
}


# COMMON_COMPARISON_V1
REGISTRY.update({'compare_years': ('none', "SELECT release_year AS year,COUNT(*) AS movies FROM dw_a_v2.dim_movie WHERE title_type='movie' AND release_year IS NOT NULL GROUP BY 1 ORDER BY 1 LIMIT %s"), 'compare_year_count': ('year', "SELECT MIN(release_year) AS year,COUNT(*) AS movies FROM dw_a_v2.dim_movie WHERE title_type='movie' AND release_year=%s LIMIT %s"), 'compare_genres': ('none', "SELECT g.genre,COUNT(*) AS movies FROM dw_a_v2.bridge_movie_genre g JOIN dw_a_v2.dim_movie m ON m.movie_id=g.movie_id WHERE m.title_type='movie' GROUP BY g.genre ORDER BY movies DESC,g.genre LIMIT %s"), 'compare_genre_count': ('genre', "SELECT MIN(g.genre) AS genre,COUNT(*) AS movies FROM dw_a_v2.bridge_movie_genre g JOIN dw_a_v2.dim_movie m ON m.movie_id=g.movie_id WHERE m.title_type='movie' AND g.genre=%s LIMIT %s")})
REGISTRY['classification_counts']=('none','SELECT decision,pages FROM opt_a_v2.classification_counts ORDER BY decision LIMIT %s')

OPTIMIZED = {
 'genre_top_movies': """SELECT m.movie_id,m.canonical_title,m.release_year,
 r.logical_review_count,r.average_score FROM dw_a_v2.dim_movie m
 JOIN dw_a_v2.bridge_movie_genre g ON g.movie_id=m.movie_id
 JOIN opt_a_v2.movie_rating r ON r.movie_id=m.movie_id
 WHERE m.is_movie_eligible AND g.genre=%s
 ORDER BY logical_review_count DESC,m.movie_id LIMIT %s""",
 'reviews_without_movie': "SELECT * FROM opt_a_v2.review_scope ORDER BY review_scope LIMIT %s"
}

def execute(cursor,qid,params,variant="baseline"):
    required,sql = REGISTRY[qid]
    if variant=="optimized": sql=OPTIMIZED.get(qid,sql)
    value = params.get(required)
    if required != 'none' and not value:
        raise ValueError(f'{required} is required')
    limit = params.get('limit',100)
    if required=='title':
        value = '%'+value+'%'
    args = (limit,) if required=='none' else (value,limit)
    return fetch(cursor,sql,args)
