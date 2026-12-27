"""Spark session and table loading.

Run this file first to check that your environment and data are fine:
    python spark/common.py
"""
import json
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
WAREHOUSE = os.environ.get("WAREHOUSE_DIR") or os.path.join(ROOT, "data", "full", "warehouse")

# pandas stores integers with nulls as double and missing text as "",
# so every column used by Spark is cast to its real type here.
# Optimized tables written by optimize.py (plain Parquet folders, no Hive/Derby needed)
OPTIMIZED = os.environ.get("OPTIMIZED_DIR") or os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "optimized")
OPTIMIZED_TABLES = ["dim_movie", "fact_review", "bridge_movie_person", "bridge_movie_genre",
                    "agg_person_movies", "agg_person_participation", "agg_actor_pair",
                    "agg_director_actor", "agg_genre_actor_pair", "agg_genre_actor_trio"]

SCHEMAS = {
    "movie": "movie_id string, primary_title string, original_title string, start_year int, "
             "runtime_minutes int, genres string, title_type string, imdb_rating double",
    "product": "product_id string, title string, media_format string, release_date_raw string, "
               "amazon_rating double, source_record_id string",
    "product_movie": "product_id string, movie_id string, match_confidence string, match_basis string",
    "person": "person_id string, canonical_name string",
    "movie_person": "movie_id string, person_id string, role string, signing_order int",
    "merge_decision": "decision_id string, entity_type string, target_entity_id string, "
                      "source_entity_id string, decision string, rule string, evidence string, "
                      "confidence string",
    "source_record": "source_record_id string, source_type string, source_uri string, "
                     "snapshot_hash string, raw_locator string, fetched_at string",
    "field_assertion": "assertion_id string, entity_type string, entity_id string, field_name string, "
                       "candidate_value string, source_type string, source_record_id string, "
                       "extract_rule string, confidence string, quality_status string",
    "field_selection": "selection_id string, entity_type string, entity_id string, field_name string, "
                       "chosen_value string, chosen_assertion_id string, candidate_count int, "
                       "selection_rule string, reason string, confidence string",
    "review_mapping": "logical_review_id string, raw_review_id string, product_id string, "
                      "reviewer_id string, match_evidence string",
    "review": "review_id string, product_id string, reviewer_id string, summary string, "
              "review_text string, score double, review_time long",
}


def get_spark(app="movies-spark"):
    # Workers must use the same interpreter as this script (matters on Windows and with venvs).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "8g"))
        # 本机有虚拟网卡时 driver host 会被探测到 100.x 之类的地址，block manager 传结果失败后
        # 重建 session 会直接 BindException；local 模式一律走回环。
        .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "127.0.0.1"))
        .config("spark.driver.bindAddress", os.environ.get("SPARK_DRIVER_BIND", "127.0.0.1"))
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "64"))
        .config("spark.sql.parquet.columnarReaderBatchSize", "512")
        .config("spark.sql.inMemoryColumnarStorage.batchSize", "512")
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "512")
        .config("spark.sql.ansi.enabled", "false")      # invalid dates/numbers become NULL
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def register_tables(spark, path=WAREHOUSE):
    """Expose each parquet file as a temporary view with the same name."""
    for table, schema in SCHEMAS.items():
        df = spark.read.parquet(os.path.join(path, f"{table}.parquet"))
        cols = []
        for field in schema.split(","):
            name, dtype = field.split()
            col = F.col(name)
            if dtype == "string":
                col = F.when(col.cast("string") != "", col.cast("string"))
            cols.append(col.cast(dtype).alias(name))
        df.select(*cols).createOrReplaceTempView(table)


def register_optimized(spark, path=OPTIMIZED):
    """Expose the tables built by optimize.py as temporary views."""
    # partition values such as a genre must stay strings
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    for table in OPTIMIZED_TABLES:
        folder = os.path.join(path, table)
        if not os.path.isdir(folder):
            raise FileNotFoundError(f"{folder} not found. Run: python spark/optimize.py")
        spark.read.parquet(folder).createOrReplaceTempView(table)


if __name__ == "__main__":
    manifest = os.path.join(WAREHOUSE, "_manifest.json")
    if os.path.exists(manifest):
        with open(manifest, encoding="utf-8") as f:
            print("Parquet generated with:", json.load(f).get("params"))
    spark = get_spark()
    register_tables(spark)
    for table in SCHEMAS:
        print(f"{table:15s}{spark.table(table).count():>12,}")
