-- Independent pilot namespace. The baseline SQLite database is never modified.
CREATE SCHEMA IF NOT EXISTS dw_a_pilot;
CREATE TABLE IF NOT EXISTS dw_a_pilot.dataset (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    payload_sha256 VARCHAR(64) NOT NULL, metadata_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dw_a_pilot.dim_movie (
    movie_id VARCHAR(80) PRIMARY KEY,canonical_title TEXT NOT NULL,
    release_year INTEGER,release_value VARCHAR(10),release_precision VARCHAR(10)
);
CREATE TABLE IF NOT EXISTS dw_a_pilot.dim_product (
    product_id VARCHAR(20) PRIMARY KEY,page_title TEXT,edition_format VARCHAR(40),
    product_class VARCHAR(40) NOT NULL,sale_date TEXT
);
CREATE TABLE IF NOT EXISTS dw_a_pilot.dim_reviewer (
    reviewer_id VARCHAR(100) PRIMARY KEY,profile_name TEXT
);
CREATE TABLE IF NOT EXISTS dw_a_pilot.dim_date (
    date_key INTEGER PRIMARY KEY,full_date DATE NOT NULL UNIQUE,year INTEGER NOT NULL,
    month INTEGER NOT NULL CHECK(month BETWEEN 1 AND 12),
    quarter INTEGER NOT NULL CHECK(quarter BETWEEN 1 AND 4),
    iso_weekday INTEGER NOT NULL CHECK(iso_weekday BETWEEN 1 AND 7)
);
CREATE TABLE IF NOT EXISTS dw_a_pilot.bridge_movie_product (
    movie_id VARCHAR(80) REFERENCES dw_a_pilot.dim_movie(movie_id),
    product_id VARCHAR(20) REFERENCES dw_a_pilot.dim_product(product_id),
    relation_type VARCHAR(40) NOT NULL, PRIMARY KEY(movie_id,product_id)
);
CREATE TABLE IF NOT EXISTS dw_a_pilot.fact_review (
    logical_review_id VARCHAR(100) PRIMARY KEY,canonical_source_review_id VARCHAR(150) NOT NULL UNIQUE,
    product_id VARCHAR(20) NOT NULL REFERENCES dw_a_pilot.dim_product(product_id),
    reviewer_id VARCHAR(100) NOT NULL REFERENCES dw_a_pilot.dim_reviewer(reviewer_id),
    score NUMERIC(6,3),helpful_votes INTEGER,total_votes INTEGER,review_time_unix BIGINT,
    movie_id VARCHAR(80) NOT NULL REFERENCES dw_a_pilot.dim_movie(movie_id),
    date_key INTEGER REFERENCES dw_a_pilot.dim_date(date_key),
    FOREIGN KEY(movie_id,product_id) REFERENCES dw_a_pilot.bridge_movie_product(movie_id,product_id)
);
CREATE TABLE IF NOT EXISTS dw_a_pilot.review_text (
    logical_review_id VARCHAR(100) PRIMARY KEY REFERENCES dw_a_pilot.fact_review(logical_review_id),
    summary TEXT,review_text TEXT
);
CREATE TABLE IF NOT EXISTS dw_a_pilot.review_source_map (
    logical_review_id VARCHAR(100) NOT NULL REFERENCES dw_a_pilot.fact_review(logical_review_id),
    source_review_id VARCHAR(150) PRIMARY KEY,relation VARCHAR(40) NOT NULL,
    file_sha256 VARCHAR(64),record_ordinal BIGINT,line_start BIGINT,line_end BIGINT
);
-- Pilot indexes, not an optimization benchmark claim.
CREATE INDEX IF NOT EXISTS idx_a_review_movie ON dw_a_pilot.fact_review(movie_id);
