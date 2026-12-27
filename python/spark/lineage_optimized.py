"""Provenance queries with narrow projections and reusable review facts."""
def install(entries,franchise):
    entries['franchise_movies']['optimized_sql']=f'''
      WITH f AS ({franchise}),
      versions AS (SELECT pm.movie_id,count(DISTINCT pm.product_id) AS versions_pages,
         count(DISTINCT p.source_record_id) AS pages_with_snapshot
         FROM product_movie pm JOIN f ON f.movie_id=pm.movie_id
         LEFT JOIN product p ON p.product_id=pm.product_id GROUP BY pm.movie_id),
      raw AS (SELECT pm.movie_id,count(DISTINCT r.review_id) AS reviews_on_pages
         FROM product_movie pm JOIN f ON f.movie_id=pm.movie_id
         JOIN review r ON r.product_id=pm.product_id GROUP BY pm.movie_id),
      dedup AS (SELECT r.movie_id,count(*) AS unique_reviews FROM fact_review r
         JOIN f ON f.movie_id=r.movie_id GROUP BY r.movie_id)
      SELECT f.start_year,f.primary_title,f.movie_id,coalesce(v.versions_pages,0) AS versions_pages,
       coalesce(v.pages_with_snapshot,0) AS pages_with_snapshot,
       coalesce(r.reviews_on_pages,0) AS reviews_on_pages,coalesce(d.unique_reviews,0) AS unique_reviews
      FROM f LEFT JOIN versions v ON v.movie_id=f.movie_id
      LEFT JOIN raw r ON r.movie_id=f.movie_id LEFT JOIN dedup d ON d.movie_id=f.movie_id
      ORDER BY f.start_year,f.movie_id'''
