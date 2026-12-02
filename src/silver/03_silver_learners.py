# Databricks notebook source
# MAGIC %md
# MAGIC # Silver – learners (SCD Type 2, pseudonymised)
# MAGIC
# MAGIC **Output**
# MAGIC * `silver.learners`: one row per learner *version*, with `valid_from`, `valid_to` and `is_current`.
# MAGIC   Intervals are half-open `[valid_from, valid_to)`; the current row has `valid_to = 9999-12-31`.
# MAGIC * `silver.learners_quarantine`: rows that cannot be placed in history (no `learner_id` or unparseable `updated_at`).
# MAGIC
# MAGIC **Pseudonymisation of `learner_ref`**
# MAGIC * `learner_ref_token = HMAC-SHA256(secret key, normalised learner_ref)`. The raw `learner_ref` is **not stored**
# MAGIC   in Silver or Gold; it exists only in Bronze, which is restricted.
# MAGIC * **Deterministic.** The same reference always gives the same token, across versions, runs and tables,
# MAGIC   so Gold can join and count distinct learners without ever seeing the reference.
# MAGIC * **Keyed, not a plain hash.** A 10-digit reference with a check digit has only about 10⁹ valid values,
# MAGIC   so a plain `sha2(learner_ref)` can be reversed by hashing every possible value in minutes. Without the
# MAGIC   key, which is held in a secret scope separately from the data, the token cannot be reversed or recomputed.
# MAGIC * Under UK GDPR this is **pseudonymisation, not anonymisation**. Whoever holds the key can re-identify,
# MAGIC   so the tokenised data is still personal data and still governed.
# MAGIC
# MAGIC **Why history is recomputed per learner instead of appended**
# MAGIC Versions can arrive late and out of order. An older version that arrives after a newer one has to be
# MAGIC inserted *into the middle* of the history, which changes the previous row's `valid_to`. A classic
# MAGIC "close the current row, open a new one" MERGE gets this wrong. Here, for every learner touched by new
# MAGIC Bronze data, the whole history is rebuilt from all of that learner's Bronze rows and swapped in with a
# MAGIC single atomic MERGE. Learners with no new data are not touched.

# COMMAND ----------

import hmac, hashlib
from pyspark.sql import functions as F, Window

spark.conf.set("spark.sql.session.timeZone", "UTC")

dbutils.widgets.text("catalog", "kl_dev")
dbutils.widgets.text("bronze_table", "")
dbutils.widgets.text("silver_schema", "silver")
dbutils.widgets.dropdown("full_refresh", "false", ["false", "true"])

CATALOG = dbutils.widgets.get("catalog")
SOURCE = dbutils.widgets.get("bronze_table") or f"{CATALOG}.bronze.learners"
SILVER = f"{CATALOG}.{dbutils.widgets.get('silver_schema')}"
FULL_REFRESH = dbutils.widgets.get("full_refresh") == "true"

TARGET = f"{SILVER}.learners"
QUARANTINE = f"{SILVER}.learners_quarantine"
STATE = f"{SILVER}._pipeline_state"
PIPELINE = "silver_learners"
OPEN_END = "9999-12-31 00:00:00"

# Fails loudly if the key is missing. There is deliberately no fallback key. (Create it with src/00b_create_secret.)
HMAC_KEY = dbutils.secrets.get(scope="kestrel", key="learner_ref_hmac_key").encode("utf-8")

@F.udf("string")
def hmac_sha256(value):
    if value is None:
        return None
    return hmac.new(HMAC_KEY, value.encode("utf-8"), hashlib.sha256).hexdigest()

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET} (
  learner_id          STRING NOT NULL,
  learner_ref_token   STRING    COMMENT 'HMAC-SHA256 of learner_ref. Raw reference is not stored outside Bronze',
  learner_ref_status  STRING    COMMENT 'valid | missing | invalid_check_digit | invalid_length',
  first_name          STRING,
  last_name           STRING,
  date_of_birth       DATE,
  postcode            STRING,
  school_code         STRING,
  guardian_phone      STRING    COMMENT 'E.164, e.g. +447700900123',
  valid_from          TIMESTAMP COMMENT 'Inclusive, UTC',
  valid_to            TIMESTAMP COMMENT 'Exclusive, UTC. 9999-12-31 for the current version',
  is_current          BOOLEAN,
  _attr_hash          STRING    COMMENT 'Hash of tracked attributes, used to detect real changes',
  _source_record_key  STRING,
  _silver_updated_at  TIMESTAMP
) COMMENT 'Learner history (SCD Type 2). Contains personal data about children: restricted.'
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {QUARANTINE} (
  _source_record_key STRING, dq_reason STRING, learner_id STRING, updated_at STRING,
  _source_file STRING, _source_row_number INT, _ingested_at TIMESTAMP, _quarantined_at TIMESTAMP
) COMMENT 'Learner rows that could not be placed in history. Raw PII is deliberately not copied here; use _source_record_key to look it up in Bronze.'
""")
spark.sql(f"CREATE TABLE IF NOT EXISTS {STATE} (pipeline STRING, bronze_watermark TIMESTAMP, updated_at TIMESTAMP)")

# COMMAND ----------

# MAGIC %md ### 1. Which learners have new data?

# COMMAND ----------

watermark = None if FULL_REFRESH else spark.sql(
    f"SELECT max(bronze_watermark) AS w FROM {STATE} WHERE pipeline = '{PIPELINE}'").first().w
bronze = spark.table(SOURCE)
increment = bronze if watermark is None else bronze.where(F.col("_ingested_at") >= F.lit(watermark))

affected = increment.select(F.trim("learner_id").alias("learner_id")).where("learner_id IS NOT NULL").distinct()
print(f"source={SOURCE} watermark={watermark} rows_in_increment={increment.count()} learners_affected={affected.count()}")

# COMMAND ----------

# MAGIC %md ### 2. Clean and standardise *all* Bronze rows for those learners

# COMMAND ----------

digits = F.regexp_replace("learner_ref", r"[^0-9]", "")
mod11_ok = F.expr("""
  aggregate(sequence(0, 8), 0, (acc, i) -> acc + cast(substr(_ref, i + 1, 1) AS INT) * (10 - i))
""")  # weighted sum of the first 9 digits (weights 10..2)

# Every Bronze row for the affected learners (full history), plus any new rows with no learner_id (to quarantine)
base = (bronze.withColumn("learner_id", F.nullif(F.trim("learner_id"), F.lit("")))
        .join(affected, "learner_id", "left_semi")
        .unionByName(increment.withColumn("learner_id", F.nullif(F.trim("learner_id"), F.lit("")))
                              .where("learner_id IS NULL")))

clean = (base
    .withColumn("_ref", F.nullif(digits, F.lit("")))
    .withColumn("_wsum", F.when(F.length("_ref") == 10, mod11_ok))
    .withColumn("_check", F.expr("CASE 11 - (_wsum % 11) WHEN 11 THEN 0 ELSE 11 - (_wsum % 11) END"))
    .withColumn("learner_ref_status", F.expr("""
        CASE WHEN _ref IS NULL THEN 'missing'
             WHEN length(_ref) <> 10 THEN 'invalid_length'
             WHEN _check = 10 OR _check <> cast(substr(_ref, 10, 1) AS INT) THEN 'invalid_check_digit'
             ELSE 'valid' END"""))
    # Only valid references are tokenised, so an invalid one can never join to a real learner's token
    .withColumn("learner_ref_token", F.when(F.col("learner_ref_status") == "valid", hmac_sha256("_ref")))
    .withColumn("first_name", F.initcap(F.trim("first_name")))
    .withColumn("last_name", F.initcap(F.trim("last_name")))
    .withColumn("date_of_birth", F.expr("try_to_date(trim(date_of_birth), 'yyyy-MM-dd')"))
    # UK postcode: upper case, single space before the 3-character inward code
    .withColumn("postcode", F.regexp_replace(F.upper(F.regexp_replace("postcode", r"\s", "")),
                                             r"^(.+)(\d[A-Z]{2})$", "$1 $2"))
    .withColumn("school_code", F.trim("school_code"))
    # Phone to E.164: strip spaces/brackets/dashes, then 07... -> +447..., 447... -> +447...
    .withColumn("_phone", F.regexp_replace("guardian_phone", r"[\s()\-]", ""))
    .withColumn("guardian_phone", F.when(F.col("_phone").startswith("+"), F.col("_phone"))
                                   .when(F.col("_phone").startswith("44"), F.concat(F.lit("+"), F.col("_phone")))
                                   .when(F.col("_phone").startswith("0"), F.concat(F.lit("+44"), F.expr("substr(_phone, 2)")))
                                   .otherwise(F.col("_phone")))
    # Two formats arrive: ISO-8601 with Z, and 'yyyy-MM-dd HH:mm:ss'. The second is assumed to be UTC (see README).
    .withColumn("valid_from", F.coalesce(F.expr("try_to_timestamp(trim(updated_at), \"yyyy-MM-dd'T'HH:mm:ssX\")"),
                                         F.expr("try_to_timestamp(trim(updated_at), 'yyyy-MM-dd HH:mm:ss')")))
    .withColumn("dq_reason", F.when(F.col("learner_id").isNull(), "null_learner_id")
                              .when(F.col("valid_from").isNull(), "invalid_updated_at"))
)

# COMMAND ----------

# MAGIC %md ### 3. Quarantine rows that cannot be placed in history

# COMMAND ----------

(clean.where("dq_reason IS NOT NULL")
 .select(F.col("_record_key").alias("_source_record_key"), "dq_reason", "learner_id", "updated_at", "_source_file",
         F.col("_source_row_number").cast("int").alias("_source_row_number"), "_ingested_at",
         F.current_timestamp().alias("_quarantined_at"))
 .createOrReplaceTempView("_rejected"))
spark.sql(f"""MERGE INTO {QUARANTINE} t USING _rejected s ON t._source_record_key = s._source_record_key
              WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------

# MAGIC %md ### 4. Build the SCD Type 2 history

# COMMAND ----------

tracked = ["learner_ref_token", "learner_ref_status", "first_name", "last_name", "date_of_birth",
           "postcode", "school_code", "guardian_phone"]
attr_hash = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in tracked]), 256)

versions = (clean.where("dq_reason IS NULL")
    .withColumn("_attr_hash", attr_hash)
    # (a) One row per learner per timestamp. This removes exact duplicates, including the same row written
    #     with a different timestamp format. If two rows share a timestamp, the latest ingested wins.
    .withColumn("_rn", F.row_number().over(Window.partitionBy("learner_id", "valid_from")
                .orderBy(F.col("_ingested_at").desc(), F.col("_source_row_number").desc())))
    .where("_rn = 1")
    # (b) Drop rows that don't change any tracked attribute (e.g. a re-sent row). These aren't new versions.
    .withColumn("_prev_hash", F.lag("_attr_hash").over(Window.partitionBy("learner_id").orderBy("valid_from")))
    .where(F.col("_prev_hash").isNull() | (F.col("_prev_hash") != F.col("_attr_hash")))
    # (c) Each version is valid until the next one starts
    .withColumn("_next_from", F.lead("valid_from").over(Window.partitionBy("learner_id").orderBy("valid_from")))
    .select("learner_id", *tracked, "valid_from",
            F.coalesce("_next_from", F.lit(OPEN_END).cast("timestamp")).alias("valid_to"),
            F.col("_next_from").isNull().alias("is_current"),
            "_attr_hash", F.col("_record_key").alias("_source_record_key"),
            F.current_timestamp().alias("_silver_updated_at")))

# COMMAND ----------

# MAGIC %md ### 5. Swap in the rebuilt history for affected learners (one atomic MERGE)

# COMMAND ----------

current_rows = spark.table(TARGET)
if not FULL_REFRESH:
    current_rows = current_rows.join(affected, "learner_id", "left_semi")

# Existing rows for these learners that are not in the rebuilt history must be removed
stale = (current_rows.join(versions.select("learner_id", "valid_from"), ["learner_id", "valid_from"], "left_anti")
         .select("learner_id", "valid_from").withColumn("_action", F.lit("delete")))
changes = versions.withColumn("_action", F.lit("upsert")).unionByName(stale, allowMissingColumns=True)
changes.createOrReplaceTempView("_changes")

cols = ["learner_id", *tracked, "valid_from", "valid_to", "is_current", "_attr_hash", "_source_record_key", "_silver_updated_at"]
spark.sql(f"""
MERGE INTO {TARGET} t
USING _changes s
ON t.learner_id = s.learner_id AND t.valid_from = s.valid_from
WHEN MATCHED AND s._action = 'delete' THEN DELETE
WHEN MATCHED AND s._action = 'upsert'
             AND (t.valid_to <> s.valid_to OR t.is_current <> s.is_current OR t._attr_hash <> s._attr_hash)
  THEN UPDATE SET {", ".join(f"{c} = s.{c}" for c in cols)}
WHEN NOT MATCHED AND s._action = 'upsert'
  THEN INSERT ({", ".join(cols)}) VALUES ({", ".join(f"s.{c}" for c in cols)})
""")

# COMMAND ----------

# MAGIC %md ### 6. Watermark and summary

# COMMAND ----------

new_watermark = increment.agg(F.max("_ingested_at")).first()[0]
if new_watermark is not None:
    spark.createDataFrame([(PIPELINE, new_watermark)], "pipeline STRING, bronze_watermark TIMESTAMP") \
         .createOrReplaceTempView("_wm")
    spark.sql(f"""
      MERGE INTO {STATE} t USING _wm s ON t.pipeline = s.pipeline
      WHEN MATCHED THEN UPDATE SET bronze_watermark = greatest(t.bronze_watermark, s.bronze_watermark),
                                   updated_at = current_timestamp()
      WHEN NOT MATCHED THEN INSERT (pipeline, bronze_watermark, updated_at)
                            VALUES (s.pipeline, s.bronze_watermark, current_timestamp())""")

display(spark.sql(f"""
  SELECT count(*) AS versions, count(DISTINCT learner_id) AS learners, count_if(is_current) AS current_rows
  FROM {TARGET}"""))
display(spark.sql(f"""SELECT learner_ref_status, count(*) AS learners FROM {TARGET}
                      WHERE is_current GROUP BY 1 ORDER BY 1"""))
