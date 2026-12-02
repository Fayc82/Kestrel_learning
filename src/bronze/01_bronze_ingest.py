# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Bronze ingestion – Kestrel Learning
# MAGIC
# MAGIC Loads the three source extracts from the landing volume into Bronze Delta tables.
# MAGIC
# MAGIC **Bronze contract**
# MAGIC * Faithful copy of what the source sent. Every business column lands as `STRING`, so type
# MAGIC   drift (e.g. `wait_time_s` arriving as `"11"`) can never fail or silently coerce the load.
# MAGIC   The original line or JSON record is also kept in `_raw`.
# MAGIC * No business cleaning or deduplication. Duplicates, late or out-of-order events, deletes
# MAGIC   and bad values are preserved here and handled in Silver, so we can always replay.
# MAGIC * Ingestion metadata on every row: source system, source file, file hash, row position,
# MAGIC   load timestamp, batch id.
# MAGIC
# MAGIC **Incremental and idempotent: two layers of protection**
# MAGIC 1. *File level.* Each file is fingerprinted with SHA-256 of its content. Files whose hash is
# MAGIC    already in `_ingestion_manifest` are skipped, so a re-run, or the same file dropped again
# MAGIC    under a new name, loads nothing.
# MAGIC 2. *Row level.* Each row gets a deterministic `_record_key = sha2(source | file_hash | row_number)`
# MAGIC    and is written with `MERGE … WHEN NOT MATCHED THEN INSERT`. If a run fails after writing
# MAGIC    data but before updating the manifest, the retry cannot double-insert.
# MAGIC
# MAGIC Data is written first and the manifest last, and only after the per-file row-count
# MAGIC reconciliation passes.

# COMMAND ----------

import uuid
from pyspark.sql import DataFrame, functions as F

dbutils.widgets.text("catalog", "kl_dev")
CATALOG = dbutils.widgets.get("catalog")

LANDING = f"/Volumes/{CATALOG}/landing/raw"
BRONZE = f"{CATALOG}.bronze"
MANIFEST = f"{BRONZE}._ingestion_manifest"

BATCH_ID = str(uuid.uuid4())
INGESTED_AT = spark.sql("SELECT current_timestamp() AS t").first().t  # one load timestamp per batch

# Expected source fields. Used to flag schema drift; unknown fields are still kept in `_raw`.
LEARNER_COLS = ["learner_id", "learner_ref", "first_name", "last_name", "date_of_birth",
                "postcode", "school_code", "guardian_phone", "updated_at"]
CDC_FIELDS = ["op", "session_id", "learner_id", "tutor_id", "programme",
              "scheduled_start", "status", "event_ts", "lsn"]
CONTACT_FIELDS = ["contact_id", "interaction_id", "contact_type", "queue", "phone_number",
                  "started_at", "wait_time_s", "answered", "abandoned", "talk_time_s",
                  "hold_time_s", "acw_time_s", "within_sl_threshold",
                  "disposition_code"]  # disposition_code first appears on API page 3

def all_string_schema(fields):
    return ", ".join(f"`{c}` STRING" for c in fields)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {MANIFEST} (
  source            STRING    COMMENT 'Logical source name',
  file_path         STRING,
  file_hash         STRING    COMMENT 'SHA-256 of file content; the idempotency key',
  file_size         BIGINT,
  file_modified_at  TIMESTAMP,
  rows_loaded       BIGINT,
  batch_id          STRING,
  ingested_at       TIMESTAMP
) COMMENT 'One row per source file successfully loaded into Bronze'
""")

# COMMAND ----------

# MAGIC %md ### Shared helpers

# COMMAND ----------

def discover_new_files(source: str, folder: str) -> DataFrame:
    """List the landing files for a source and drop any whose content hash is already loaded."""
    files = (spark.read.format("binaryFile").load(f"{LANDING}/{folder}")
             .select(F.col("path").alias("file_path"),
                     F.sha2(F.col("content"), 256).alias("file_hash"),
                     F.col("length").alias("file_size"),
                     F.col("modificationTime").alias("file_modified_at"),
                     # Strip a UTF-8 byte-order mark if present
                     F.regexp_replace(F.decode("content", "UTF-8"), "^﻿", "").alias("file_text")))
    already_loaded = spark.table(MANIFEST).where(F.col("source") == source).select("file_hash")
    # The same content arriving twice in one drop is loaded once
    return files.join(already_loaded, "file_hash", "left_anti").dropDuplicates(["file_hash"])


def add_metadata(df: DataFrame, source: str) -> DataFrame:
    return (df
            .withColumn("_source_system", F.lit(source))
            .withColumn("_ingested_at", F.lit(INGESTED_AT).cast("timestamp"))
            .withColumn("_batch_id", F.lit(BATCH_ID))
            .withColumn("_record_key", F.sha2(F.concat_ws("|", F.lit(source), F.col("_source_file_hash"),
                                                          F.col("_source_row_number").cast("string")), 256)))


def lines_of(files: DataFrame) -> DataFrame:
    """One row per physical line, with a deterministic 1-based line number."""
    return files.select(
        F.col("file_path").alias("_source_file"),
        F.col("file_hash").alias("_source_file_hash"),
        F.col("file_modified_at").alias("_source_file_modified_at"),
        F.posexplode(F.split("file_text", "\r?\n")).alias("_pos", "_raw"),
    ).withColumn("_source_row_number", F.col("_pos") + 1).drop("_pos")


def merge_append(df: DataFrame, table: str) -> None:
    """Insert rows whose _record_key is not already present. Re-running is a no-op."""
    if not spark.catalog.tableExists(table):
        df.limit(0).write.format("delta").saveAsTable(table)
    df.createOrReplaceTempView("_incoming")
    spark.sql(f"""
        MERGE WITH SCHEMA EVOLUTION INTO {table} AS t
        USING _incoming AS s
        ON t._record_key = s._record_key
        WHEN NOT MATCHED THEN INSERT *
    """)


def reconcile_and_register(source: str, table: str, new_files: DataFrame, expected: DataFrame) -> list:
    """Check each new file's row count in the table against its expected count, then record it in the manifest."""
    landed = (spark.table(table).groupBy(F.col("_source_file_hash").alias("file_hash"))
              .agg(F.count("*").alias("rows_loaded")))
    check = expected.join(landed, "file_hash", "left").fillna(0, ["rows_loaded"])
    mismatches = check.where("rows_expected <> rows_loaded").collect()
    if mismatches:
        raise AssertionError(f"[{source}] row-count reconciliation failed: {mismatches}")

    (new_files.join(check, "file_hash")
     .select(F.lit(source).alias("source"), "file_path", "file_hash", "file_size", "file_modified_at",
             "rows_loaded", F.lit(BATCH_ID).alias("batch_id"),
             F.lit(INGESTED_AT).cast("timestamp").alias("ingested_at"))
     .createOrReplaceTempView("_manifest_rows"))
    spark.sql(f"""
        MERGE INTO {MANIFEST} AS t USING _manifest_rows AS s
        ON t.source = s.source AND t.file_hash = s.file_hash
        WHEN NOT MATCHED THEN INSERT *
    """)
    return [(r.file_hash[:12], r.rows_expected, r.rows_loaded) for r in check.collect()]

# COMMAND ----------

# MAGIC %md ### 1. Learners (CSV from the Bookings MySQL database)

# COMMAND ----------

def ingest_learners():
    source, table = "learners", f"{BRONZE}.learners"
    new_files = discover_new_files(source, "learners/*.csv")
    if new_files.isEmpty():
        return "no new files"

    lines = lines_of(new_files)

    # The header must match the expected contract. Fail loudly on an unexpected change
    # instead of mis-mapping columns.
    for h in lines.where("_source_row_number = 1").select("_source_file", "_raw").collect():
        header = [c.strip() for c in h._raw.split(",")]
        if header != LEARNER_COLS:
            raise ValueError(f"Unexpected learners header in {h._source_file}: {header}")

    records = lines.where("_source_row_number > 1 AND trim(_raw) <> ''")
    parsed = (records
              .withColumn("_rec", F.from_csv("_raw", all_string_schema(LEARNER_COLS)))
              .select("_rec.*", "_raw", "_source_file", "_source_file_hash",
                      "_source_file_modified_at", "_source_row_number"))
    merge_append(add_metadata(parsed, source), table)

    expected = records.groupBy(F.col("_source_file_hash").alias("file_hash")).agg(F.count("*").alias("rows_expected"))
    return reconcile_and_register(source, table, new_files, expected)

# COMMAND ----------

# MAGIC %md ### 2. Sessions CDC (JSON Lines from MySQL change data capture)

# COMMAND ----------

def ingest_sessions_cdc():
    source, table = "sessions_cdc", f"{BRONZE}.sessions_cdc"
    new_files = discover_new_files(source, "sessions_cdc/*.jsonl")
    if new_files.isEmpty():
        return "no new files"

    records = lines_of(new_files).where("trim(_raw) <> ''")
    parsed = (records
              .withColumn("_rec", F.from_json("_raw", all_string_schema(CDC_FIELDS)))
              .withColumn("_keys", F.expr("json_object_keys(_raw)"))  # NULL when the line is not valid JSON
              .select("_rec.*", "_raw",
                      F.col("_keys").isNull().alias("_is_malformed"),
                      F.array_except("_keys", F.array(*[F.lit(c) for c in CDC_FIELDS])).alias("_unexpected_fields"),
                      "_source_file", "_source_file_hash", "_source_file_modified_at", "_source_row_number"))
    merge_append(add_metadata(parsed, source), table)

    expected = records.groupBy(F.col("_source_file_hash").alias("file_hash")).agg(F.count("*").alias("rows_expected"))
    return reconcile_and_register(source, table, new_files, expected)

# COMMAND ----------

# MAGIC %md ### 3. Contacts (paginated contact-centre REST API, one JSON file per page)

# COMMAND ----------

PAGE_SCHEMA = "page STRING, page_size STRING, next_page_token STRING, data ARRAY<STRING>"

def ingest_contacts():
    source, table = "contacts", f"{BRONZE}.contacts"
    new_files = discover_new_files(source, "contacts/*.json")
    if new_files.isEmpty():
        return "no new files"

    pages = new_files.select(
        F.col("file_path").alias("_source_file"),
        F.col("file_hash").alias("_source_file_hash"),
        F.col("file_modified_at").alias("_source_file_modified_at"),
        F.from_json("file_text", PAGE_SCHEMA).alias("_page"))

    malformed = pages.where("_page IS NULL OR _page.data IS NULL").select("_source_file").collect()
    if malformed:
        raise ValueError(f"API page file(s) without a data array: {[r._source_file for r in malformed]}")

    # Each element of data[] is kept as its raw JSON text and its position in the page
    records = pages.select(
        "_source_file", "_source_file_hash", "_source_file_modified_at",
        F.col("_page.page").alias("_api_page"),
        F.col("_page.page_size").alias("_api_page_size"),
        F.col("_page.next_page_token").alias("_api_next_page_token"),
        F.posexplode("_page.data").alias("_pos", "_raw"),
    ).withColumn("_source_row_number", F.col("_pos") + 1).drop("_pos")

    parsed = (records
              .withColumn("_rec", F.from_json("_raw", all_string_schema(CONTACT_FIELDS)))
              .withColumn("_keys", F.expr("json_object_keys(_raw)"))
              .select("_rec.*", "_raw",
                      F.array_except("_keys", F.array(*[F.lit(c) for c in CONTACT_FIELDS])).alias("_unexpected_fields"),
                      "_api_page", "_api_page_size", "_api_next_page_token",
                      "_source_file", "_source_file_hash", "_source_file_modified_at", "_source_row_number"))
    merge_append(add_metadata(parsed, source), table)

    # Page-level contract check: page_size should equal the number of records on the page
    size_mismatch = (records.groupBy("_source_file", "_api_page_size").agg(F.count("*").alias("n"))
                     .where("cast(_api_page_size AS INT) <> n").collect())
    if size_mismatch:
        print(f"WARNING [{source}] page_size does not match record count: {size_mismatch}")

    expected = records.groupBy(F.col("_source_file_hash").alias("file_hash")).agg(F.count("*").alias("rows_expected"))
    return reconcile_and_register(source, table, new_files, expected)

# COMMAND ----------

# MAGIC %md ### Run

# COMMAND ----------

results = {
    "learners": ingest_learners(),
    "sessions_cdc": ingest_sessions_cdc(),
    "contacts": ingest_contacts(),
}
print(f"batch_id={BATCH_ID} ingested_at={INGESTED_AT}")
for source, outcome in results.items():
    print(f"{source:14s} -> {outcome}")

# COMMAND ----------

# Schema drift report: fields the source sent that are outside the expected contract.
# They are still preserved in `_raw`; this is an alert, not a failure.
for t in ["sessions_cdc", "contacts"]:
    drift = spark.sql(f"SELECT DISTINCT explode(_unexpected_fields) AS field FROM {BRONZE}.{t}").collect()
    print(f"{t}: unexpected fields = {[r.field for r in drift] or 'none'}")

display(spark.sql(f"SELECT * FROM {MANIFEST} ORDER BY ingested_at, source, file_path"))