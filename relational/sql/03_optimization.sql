CREATE TABLE opt_a_v2.movie_rating AS
SELECT m.movie_id,COUNT(f.logical_review_id) AS logical_review_count,
    COUNT(CASE WHEN f.score_valid THEN 1 END) AS score_count,
    COALESCE(SUM(CASE WHEN f.score_valid THEN f.score END),0) AS score_sum,
    AVG(CASE WHEN f.score_valid THEN f.score END) AS average_score,
    COUNT(CASE WHEN f.score_valid AND f.score>=4 THEN 1 END) AS positive_score_review_count
FROM dw_a_v2.dim_movie m LEFT JOIN dw_a_v2.fact_review f ON f.movie_id=m.movie_id
GROUP BY m.movie_id;
ALTER TABLE opt_a_v2.movie_rating ADD PRIMARY KEY(movie_id);
CREATE TABLE opt_a_v2.movie_credit AS
SELECT DISTINCT b.movie_id,b.person_id,
       CASE WHEN b.role IN ('actor','actress') THEN 'actor' ELSE 'director' END AS credit_role
FROM dw_a_v2.bridge_movie_person b JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id
WHERE m.is_movie_eligible AND b.role IN ('actor','actress','director');
ALTER TABLE opt_a_v2.movie_credit ADD PRIMARY KEY(movie_id,person_id,credit_role);
CREATE INDEX idx_opt_credit_person ON opt_a_v2.movie_credit(person_id,credit_role,movie_id);
CREATE TABLE opt_a_v2.review_unindexed AS SELECT * FROM dw_a_v2.fact_review;
-- Partitioned copy DDL is generated separately from actual date bounds by optimize.py.
