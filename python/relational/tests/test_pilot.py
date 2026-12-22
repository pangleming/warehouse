import csv
import sqlite3

import pytest

from warehouse.load import copy_csv
from warehouse.prepare import extract, save_snapshot


def fixture():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.executescript("""
      CREATE TABLE Movie(movie_id,canonical_title,release_year,works_first_release_date,release_precision);
      CREATE TABLE ProductMovie(movie_id,product_id,relation_type);
      CREATE TABLE ProductEdition(product_id,page_title,edition_format,product_class,sale_date);
      CREATE TABLE Reviewer(reviewer_id,profile_name);
      CREATE TABLE Review(source_review_id,logical_review_id,product_id,reviewer_id,score,
        helpful_votes,total_votes,review_time_unix,summary,review_text);
      CREATE TABLE LogicalReview(logical_review_id,canonical_source_review_id);
      CREATE TABLE ReviewMapping(logical_review_id,source_review_id,relation);
      CREATE TABLE SourceRecord(source_record_id,file_sha256,record_ordinal,line_start,line_end);
      CREATE TABLE MovieRatingSummary(movie_id,included_product_count,logical_review_count,score_count,score_sum);
      INSERT INTO Movie VALUES('m','Example',2001,'2001','year');
      INSERT INTO ProductMovie VALUES('m','p','single'),('m','box','box_set_member');
      INSERT INTO ProductEdition VALUES('p','DVD','dvd','movie',NULL),('box','Set','dvd','box_set',NULL);
      INSERT INTO Reviewer VALUES('u','User');
      INSERT INTO Review VALUES('r','l','p','u',4,0,0,0,'Hello','A'),
        ('dup','l','p','u',4,0,0,0,'Hello','A'),('rb','lb','box','u',1,0,0,0,'Box','B');
      INSERT INTO LogicalReview VALUES('l','r'),('lb','rb');
      INSERT INTO ReviewMapping VALUES('l','r','canonical'),('l','dup','duplicate_observation');
      INSERT INTO SourceRecord VALUES('r','abc',1,1,9),('dup','abc',2,10,18);
      INSERT INTO MovieRatingSummary VALUES('m',1,1,1,4);
    """)
    return c


def test_dedup_boxset_date_precision_and_lineage():
    with fixture() as c:
        p = extract(c,["m"])
    assert len(p["tables"]["fact_review"]) == 1
    assert len(p["tables"]["review_source_map"]) == 2
    assert p["references"][0]["version_count"] == 2
    assert p["tables"]["dim_movie"][0]["release_value"] == "2001"
    assert p["tables"]["dim_date"][0]["full_date"] == "1970-01-01"


def test_ambiguous_single_mapping_is_rejected():
    with fixture() as c:
        c.execute("INSERT INTO ProductMovie VALUES('outside_sample','p','single')")
        with pytest.raises(ValueError,match="Ambiguous"):
            extract(c,["m"])


def test_mismatched_baseline_is_rejected():
    with fixture() as c:
        c.execute("UPDATE MovieRatingSummary SET score_sum=99")
        with pytest.raises(ValueError,match="reconciliation"):
            extract(c,["m"])


def test_copy_preserves_quotes_multiline_empty_and_null_marker():
    values = ['hello,"world"\nnext',"",None,"\\N","中文"]
    data = copy_csv([{"value":v} for v in values],["value"])
    lines = data.getvalue()
    assert '\n\\N\n' in lines and '"\\N"' in lines
    assert [r[0] for r in csv.reader(data)] == [v if v is not None else "\\N" for v in values]
    with pytest.raises(ValueError,match="NUL"):
        copy_csv([{"value":"bad\x00text"}],["value"])


def test_reexport_preserves_payload_bytes_for_idempotent_load(tmp_path):
    path = tmp_path / "pilot.json"
    save_snapshot(path,{"tables":{"x":[]},"metadata":{"exported_at_utc":"first","scope":"pilot"}})
    before = path.read_bytes()
    save_snapshot(path,{"metadata":{"scope":"pilot","exported_at_utc":"second"},"tables":{"x":[]}})
    assert path.read_bytes() == before
