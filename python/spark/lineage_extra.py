"""Single-entity lineage, using existing shared provenance tables."""
def install(lineage):
    lineage('field_lineage','Field candidates and their registered source snapshot.', '''
      SELECT s.entity_id AS movie_id,s.field_name,s.chosen_value,s.reason,s.chosen_assertion_id,
             a.assertion_id,a.candidate_value,a.extract_rule,a.source_record_id,
             src.source_uri,src.snapshot_hash
      FROM field_selection s LEFT JOIN field_assertion a
        ON a.entity_type=s.entity_type AND a.entity_id=s.entity_id AND a.field_name=s.field_name
      LEFT JOIN source_record src ON src.source_record_id=a.source_record_id
      WHERE s.entity_type='movie' AND s.entity_id=:movie_id AND s.field_name=:field
      ORDER BY s.field_name,a.assertion_id LIMIT :limit''')
    lineage('review_origin','Raw block and product behind a logical review.', '''
      SELECT logical_review_id,raw_review_id,product_id,reviewer_id,match_evidence
      FROM review_mapping WHERE logical_review_id=:review_id ORDER BY raw_review_id LIMIT :limit''')
