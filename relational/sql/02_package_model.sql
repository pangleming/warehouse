-- Fixed namespace for the supplied snapshot. Source rows remain in src_a_v2.
CREATE TABLE dw_a_v2.dim_movie AS
SELECT movie_id,primary_title AS canonical_title,original_title,
       CAST(start_year AS INTEGER) AS release_year,
       CASE WHEN start_year IS NULL THEN NULL ELSE 'year' END AS release_precision,
       CAST(runtime_minutes AS INTEGER) AS runtime_minutes,title_type,imdb_rating,
       title_type='movie' AS is_movie_eligible
FROM src_a_v2.movie;
ALTER TABLE dw_a_v2.dim_movie ADD PRIMARY KEY(movie_id);
CREATE TABLE dw_a_v2.dim_product AS
SELECT product_id,title AS page_title,media_format AS edition_format,format_values,studio,
       release_date_raw,amazon_rating,breadcrumb,source_record_id,source,FALSE AS metadata_missing
FROM src_a_v2.product;
-- Preserve reviews whose ASIN has no supplied product row, with explicit unknown metadata.
INSERT INTO dw_a_v2.dim_product(product_id,metadata_missing)
SELECT DISTINCT r.product_id,TRUE FROM src_a_v2.review r
WHERE NOT EXISTS(SELECT 1 FROM src_a_v2.product p WHERE p.product_id=r.product_id);
ALTER TABLE dw_a_v2.dim_product ADD PRIMARY KEY(product_id);
CREATE TABLE dw_a_v2.dim_person AS SELECT * FROM src_a_v2.person;
ALTER TABLE dw_a_v2.dim_person ADD PRIMARY KEY(person_id);
CREATE TABLE dw_a_v2.dim_reviewer AS SELECT * FROM src_a_v2.reviewer;
ALTER TABLE dw_a_v2.dim_reviewer ADD PRIMARY KEY(reviewer_id);
CREATE TABLE dw_a_v2.bridge_movie_product AS SELECT * FROM src_a_v2.product_movie;
ALTER TABLE dw_a_v2.bridge_movie_product ADD PRIMARY KEY(movie_id,product_id);
ALTER TABLE dw_a_v2.bridge_movie_product ADD FOREIGN KEY(movie_id) REFERENCES dw_a_v2.dim_movie(movie_id);
ALTER TABLE dw_a_v2.bridge_movie_product ADD FOREIGN KEY(product_id) REFERENCES dw_a_v2.dim_product(product_id);
CREATE TABLE dw_a_v2.bridge_movie_person AS SELECT * FROM src_a_v2.movie_person;
ALTER TABLE dw_a_v2.bridge_movie_person ADD PRIMARY KEY(movie_id,person_id,role);
ALTER TABLE dw_a_v2.bridge_movie_person ADD FOREIGN KEY(movie_id) REFERENCES dw_a_v2.dim_movie(movie_id);
ALTER TABLE dw_a_v2.bridge_movie_person ADD FOREIGN KEY(person_id) REFERENCES dw_a_v2.dim_person(person_id);
CREATE TABLE dw_a_v2.bridge_movie_genre(movie_id TEXT NOT NULL REFERENCES dw_a_v2.dim_movie(movie_id),
    genre TEXT NOT NULL,PRIMARY KEY(movie_id,genre));
-- Rows are generated from the actual comma-separated IMDb genres by the loader.
CREATE TABLE dw_a_v2.dim_genre(genre TEXT PRIMARY KEY);
CREATE TABLE dw_a_v2.dim_date AS
SELECT DISTINCT CAST(to_char(to_timestamp(review_time) AT TIME ZONE 'UTC','YYYYMMDD') AS INTEGER) AS date_key,
    CAST(to_timestamp(review_time) AT TIME ZONE 'UTC' AS DATE) AS full_date,
    CAST(EXTRACT(YEAR FROM to_timestamp(review_time) AT TIME ZONE 'UTC') AS INTEGER) AS year,
    CAST(EXTRACT(MONTH FROM to_timestamp(review_time) AT TIME ZONE 'UTC') AS INTEGER) AS month,
    CAST(EXTRACT(QUARTER FROM to_timestamp(review_time) AT TIME ZONE 'UTC') AS INTEGER) AS quarter,
    CAST(EXTRACT(ISODOW FROM to_timestamp(review_time) AT TIME ZONE 'UTC') AS INTEGER) AS iso_weekday
FROM src_a_v2.review WHERE review_time IS NOT NULL;
ALTER TABLE dw_a_v2.dim_date ADD PRIMARY KEY(date_key);
CREATE TABLE dw_a_v2.product_movie_resolution AS
SELECT p.product_id,COUNT(b.movie_id) AS mapping_count,
    CASE WHEN COUNT(b.movie_id)=1 AND MAX(CASE WHEN b.supports_bundle THEN 1 ELSE 0 END)=0
         AND MAX(CASE WHEN m.is_movie_eligible THEN 1 ELSE 0 END)=1
         THEN MIN(b.movie_id) ELSE NULL END AS eligible_movie_id
FROM dw_a_v2.dim_product p LEFT JOIN dw_a_v2.bridge_movie_product b ON b.product_id=p.product_id
LEFT JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id GROUP BY p.product_id;
ALTER TABLE dw_a_v2.product_movie_resolution ADD PRIMARY KEY(product_id);
CREATE TABLE dw_a_v2.fact_review AS
SELECT r.review_id AS logical_review_id,r.product_id,r.reviewer_id,r.score,
       r.helpfulness AS helpfulness_raw,CAST(r.review_time AS BIGINT) AS review_time_unix,
       r.review_datetime AS source_review_datetime,
       CAST(to_char(to_timestamp(r.review_time) AT TIME ZONE 'UTC','YYYYMMDD') AS INTEGER) AS date_key,
       pm.eligible_movie_id AS movie_id,
       CASE WHEN r.score BETWEEN 1 AND 5 THEN TRUE ELSE FALSE END AS score_valid
FROM src_a_v2.review r JOIN dw_a_v2.product_movie_resolution pm ON pm.product_id=r.product_id;
ALTER TABLE dw_a_v2.fact_review ADD PRIMARY KEY(logical_review_id);
ALTER TABLE dw_a_v2.fact_review ADD FOREIGN KEY(product_id) REFERENCES dw_a_v2.dim_product(product_id);
ALTER TABLE dw_a_v2.fact_review ADD FOREIGN KEY(reviewer_id) REFERENCES dw_a_v2.dim_reviewer(reviewer_id);
ALTER TABLE dw_a_v2.fact_review ADD FOREIGN KEY(movie_id) REFERENCES dw_a_v2.dim_movie(movie_id);
ALTER TABLE dw_a_v2.fact_review ADD FOREIGN KEY(date_key) REFERENCES dw_a_v2.dim_date(date_key);
CREATE TABLE dw_a_v2.review_text AS SELECT review_id AS logical_review_id,summary,review_text FROM src_a_v2.review;
ALTER TABLE dw_a_v2.review_text ADD PRIMARY KEY(logical_review_id);
ALTER TABLE dw_a_v2.review_text ADD FOREIGN KEY(logical_review_id) REFERENCES dw_a_v2.fact_review(logical_review_id);
CREATE VIEW dw_a_v2.review_source_map AS SELECT * FROM src_a_v2.review_mapping;
CREATE VIEW dw_a_v2.source_record AS SELECT * FROM src_a_v2.source_record;
CREATE VIEW dw_a_v2.field_assertion AS SELECT * FROM src_a_v2.field_assertion;
CREATE VIEW dw_a_v2.field_selection AS SELECT * FROM src_a_v2.field_selection;
CREATE VIEW dw_a_v2.merge_decision AS SELECT * FROM src_a_v2.merge_decision;
CREATE VIEW dw_a_v2.person_alias AS SELECT * FROM src_a_v2.person_alias;
CREATE INDEX idx_v2_review_movie ON dw_a_v2.fact_review(movie_id);
CREATE INDEX idx_v2_review_date ON dw_a_v2.fact_review(date_key);
CREATE INDEX idx_v2_person_role_movie ON dw_a_v2.bridge_movie_person(person_id,role,movie_id);
CREATE INDEX idx_v2_product_movie ON dw_a_v2.bridge_movie_product(product_id,movie_id);
CREATE INDEX idx_v2_genre_movie ON dw_a_v2.bridge_movie_genre(genre,movie_id);
CREATE INDEX idx_v2_movie_year ON dw_a_v2.dim_movie(release_year);
CREATE INDEX idx_v2_assertion_source ON src_a_v2.field_assertion(source_record_id);
CREATE INDEX idx_v2_selection_entity ON src_a_v2.field_selection(entity_type,entity_id,field_name);
CREATE INDEX idx_v2_assertion_id ON src_a_v2.field_assertion(assertion_id);
CREATE INDEX idx_v2_source_id ON src_a_v2.source_record(source_record_id);
