\set ON_ERROR_STOP on
SET statement_timeout=0;
CREATE TABLE opt_a_v2.review_daily AS
 SELECT date_key,COUNT(*) AS logical_review_count,
 COUNT(CASE WHEN score_valid THEN 1 END) AS score_count,
 COALESCE(SUM(CASE WHEN score_valid THEN score END),0) AS score_sum
 FROM dw_a_v2.fact_review WHERE movie_id IS NOT NULL GROUP BY date_key;
CREATE TABLE opt_a_v2.review_scope AS
 SELECT CASE WHEN movie_id IS NULL THEN 'review_of_unmapped_product'
 ELSE 'mapped_to_movie' END AS review_scope,COUNT(*) AS logical_review_count
 FROM dw_a_v2.fact_review GROUP BY 1;
CREATE INDEX IF NOT EXISTS idx_repair_origin_logical ON src_a_v2.review_mapping(logical_review_id);
CREATE INDEX IF NOT EXISTS idx_repair_source_id ON src_a_v2.source_record(source_record_id);
GRANT SELECT ON ALL TABLES IN SCHEMA opt_a_v2 TO a_reader;
ANALYZE opt_a_v2.review_daily;
ANALYZE opt_a_v2.review_scope;
SELECT 'daily_reconciled',SUM(logical_review_count),SUM(score_count),SUM(score_sum) FROM opt_a_v2.review_daily;
