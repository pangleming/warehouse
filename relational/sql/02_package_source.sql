-- Generated from the verified Parquet schemas; snapshot b726b836ec70261df6e9664b4e73df0353c077f2b388d7f293a764d75583fa2f

CREATE SCHEMA IF NOT EXISTS src_a_v2;

CREATE TABLE src_a_v2.movie(
    movie_id TEXT,
    primary_title TEXT,
    original_title TEXT,
    start_year DOUBLE PRECISION,
    runtime_minutes DOUBLE PRECISION,
    genres TEXT,
    title_type TEXT,
    imdb_rating DOUBLE PRECISION,
    n_product_editions BIGINT
);

CREATE TABLE src_a_v2.product(
    product_id TEXT,
    title TEXT,
    media_format TEXT,
    format_values TEXT,
    studio TEXT,
    release_date_raw TEXT,
    amazon_rating DOUBLE PRECISION,
    breadcrumb TEXT,
    source_record_id TEXT,
    source TEXT
);

CREATE TABLE src_a_v2.person(
    person_id TEXT,
    canonical_name TEXT,
    birth_year DOUBLE PRECISION,
    death_year DOUBLE PRECISION,
    professions TEXT,
    external_id TEXT,
    external_id_source TEXT,
    n_titles BIGINT,
    n_director BIGINT,
    n_writer BIGINT,
    n_cast BIGINT,
    n_other BIGINT
);

CREATE TABLE src_a_v2.reviewer(
    reviewer_id TEXT,
    display_name TEXT,
    review_count BIGINT
);

CREATE TABLE src_a_v2.review(
    review_id TEXT,
    product_id TEXT,
    reviewer_id TEXT,
    summary TEXT,
    review_text TEXT,
    score DOUBLE PRECISION,
    review_time DOUBLE PRECISION,
    review_datetime TEXT,
    helpfulness TEXT
);

CREATE TABLE src_a_v2.product_movie(
    product_id TEXT,
    movie_id TEXT,
    match_basis TEXT,
    match_confidence TEXT,
    title_similarity DOUBLE PRECISION,
    director_matches BIGINT,
    actor_matches BIGINT,
    supports_bundle BOOLEAN,
    source TEXT
);

CREATE TABLE src_a_v2.movie_person(
    movie_id TEXT,
    person_id TEXT,
    role TEXT,
    signing_order DOUBLE PRECISION,
    character_name TEXT,
    source TEXT
);

CREATE TABLE src_a_v2.person_alias(
    person_id TEXT,
    alias TEXT,
    alias_norm TEXT,
    alias_type TEXT,
    source TEXT,
    observed_count TEXT
);

CREATE TABLE src_a_v2.review_mapping(
    logical_review_id TEXT,
    raw_review_id TEXT,
    product_id TEXT,
    reviewer_id TEXT,
    match_evidence TEXT
);

CREATE TABLE src_a_v2.source_record(
    source_record_id TEXT,
    source_type TEXT,
    source_uri TEXT,
    snapshot_hash TEXT,
    raw_locator TEXT,
    fetched_at TEXT,
    entity_hint TEXT
);

CREATE TABLE src_a_v2.field_assertion(
    assertion_id TEXT,
    entity_type TEXT,
    entity_id TEXT,
    field_name TEXT,
    candidate_value TEXT,
    source_type TEXT,
    source_record_id TEXT,
    extract_rule TEXT,
    confidence TEXT,
    quality_status TEXT
);

CREATE TABLE src_a_v2.field_selection(
    selection_id TEXT,
    entity_type TEXT,
    entity_id TEXT,
    field_name TEXT,
    chosen_value TEXT,
    chosen_assertion_id TEXT,
    candidate_count TEXT,
    selection_rule TEXT,
    reason TEXT,
    confidence TEXT
);

CREATE TABLE src_a_v2.merge_decision(
    decision_id TEXT,
    entity_type TEXT,
    target_entity_id TEXT,
    source_entity_id TEXT,
    decision TEXT,
    rule TEXT,
    evidence TEXT,
    confidence TEXT
);
