# Databricks notebook source
# MAGIC %md
# MAGIC # Silver – contacts (contact-centre API)
# MAGIC
# MAGIC **Output:** `silver.contacts`, one row per `contact_id` with proper types, and `silver.contacts_quarantine`.
# MAGIC
# MAGIC * **Duplicates across pages are dropped.** The latest copy wins: latest ingested, then highest page.
# MAGIC   In this feed the later copy is the more complete one, because it carries `disposition_code`.
# MAGIC * **Types are repaired, not rejected.** `wait_time_s` arriving as `"11"`, and timestamps ending `Z` or `+00:00`,
# MAGIC   are both cast cleanly.
# MAGIC * **Field-level handling of bad values.** A negative duration nulls *that field only* and adds a warning.
# MAGIC   The contact still counts towards volumes and Service Level (its wait and answer fields are fine) but is
# MAGIC   excluded from average handle time. Quarantining the whole row would understate contact volumes.
# MAGIC * Each row carries `dq_warnings`, so every downstream exclusion can be explained.

# COMMAND ----------

from pyspark.sql import functions as F, Window

spark.conf.set("spark.sql.session.timeZone", "UTC")

dbutils.widgets.text("catalog", "kl_dev")
dbutils.widgets.text("bronze_table", "")
dbutils.widgets.text("silver_schema", "silver")
dbutils.widgets.dropdown("full_refresh", "false", ["false", "true"])

CATALOG = dbutils.widgets.get("catalog")
SOURCE = dbutils.widgets.get("bronze_table") or f"{CATALOG}.bronze.contacts"
SILVER = f"{CATALOG}.{dbutils.widgets.get('silver_schema')}"
FULL_REFRESH = dbutils.widgets.get("full_refresh") == "true"

TARGET = f"{SILVER}.contacts"
QUARANTINE = f"{SILVER}.contacts_quarantine"
STATE = f"{SILVER}._pipeline_state"
PIPELINE = "silver_contacts"
SL_THRESHOLD_S = 30

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET} (
  contact_id            STRING NOT NULL,
  interaction_id        STRING   COMMENT 'Shared by all legs of one call (e.g. a transfer to Escalations)',
  contact_type          STRING   COMMENT 'inbound | outbound',
  queue                 STRING,
  phone_number          STRING   COMMENT 'E.164. Personal data',
  started_at            TIMESTAMP COMMENT 'UTC',
  wait_time_s           INT,
  answered              BOOLEAN,
  abandoned             BOOLEAN,
  talk_time_s           INT,
  hold_time_s           INT,
  acw_time_s            INT,
  within_sl_source      BOOLEAN  COMMENT 'Flag as sent by the source. Gold recomputes SL from wait_time_s',
  disposition_code      STRING   COMMENT 'Only sent from API page 3 onwards',
  dq_warnings           ARRAY<STRING>,
  _api_page             INT,
  _bronze_ingested_at   TIMESTAMP,
  _source_record_key    STRING,
  _silver_updated_at    TIMESTAMP
) COMMENT 'Contact-centre contacts, one row per contact_id'
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {QUARANTINE} (
  _source_record_key STRING, dq_reason STRING, contact_id STRING, contact_type STRING, started_at STRING,
  _raw STRING, _source_file STRING, _api_page STRING, _ingested_at TIMESTAMP, _quarantined_at TIMESTAMP
)""")
spark.sql(f"CREATE TABLE IF NOT EXISTS {STATE} (pipeline STRING, bronze_watermark TIMESTAMP, updated_at TIMESTAMP)")

# COMMAND ----------

watermark = None if FULL_REFRESH else spark.sql(
    f"SELECT max(bronze_watermark) AS w FROM {STATE} WHERE pipeline = '{PIPELINE}'").first().w
bronze = spark.table(SOURCE)
increment = bronze if watermark is None else bronze.where(F.col("_ingested_at") >= F.lit(watermark))
print(f"source={SOURCE} watermark={watermark} rows_in_increment={increment.count()}")

# COMMAND ----------

# MAGIC %md ### Type, standardise and check

# COMMAND ----------

def to_int(c):   return F.expr(f"try_cast(trim({c}) AS INT)")
def to_bool(c):  return F.expr(f"try_cast(lower(trim({c})) AS BOOLEAN)")
duration_cols = ["wait_time_s", "talk_time_s", "hold_time_s", "acw_time_s"]

phone = F.regexp_replace("phone_number", r"[\s()\-]", "")
typed = increment.select(
    F.nullif(F.trim("contact_id"), F.lit("")).alias("contact_id"),
    F.trim("interaction_id").alias("interaction_id"),
    F.lower(F.trim("contact_type")).alias("contact_type"),
    F.trim("queue").alias("queue"),
    F.when(phone.startswith("+"), phone).when(phone.startswith("0"), F.concat(F.lit("+44"), phone.substr(F.lit(2), F.lit(20))))
     .otherwise(phone).alias("phone_number"),
    F.expr("try_to_timestamp(trim(started_at))").alias("started_at"),
    *[to_int(c).alias(f"_{c}") for c in duration_cols],
    *[F.col(c).alias(f"_{c}_raw") for c in duration_cols],
    to_bool("answered").alias("answered"),
    to_bool("abandoned").alias("abandoned"),
    to_bool("within_sl_threshold").alias("within_sl_source"),
    F.trim("disposition_code").alias("disposition_code"),
    F.expr("try_cast(_api_page AS INT)").alias("_api_page"),
    F.col("_ingested_at").alias("_bronze_ingested_at"),
    F.col("_record_key").alias("_source_record_key"),
    F.col("started_at").alias("_started_at_raw"), "_raw", "_source_file",
)

# Row-level rules: rows that cannot be used at all go to quarantine
dq_reason = (F.when(F.col("contact_id").isNull(), "null_contact_id")
              .when(~F.col("contact_type").isin("inbound", "outbound") | F.col("contact_type").isNull(), "invalid_contact_type")
              .when(F.col("started_at").isNull(), "invalid_started_at"))

# Field-level rules: keep the row, null the bad value, record why
warnings = [F.when(F.col(f"_{c}") < 0, F.lit(f"negative_{c}")) for c in duration_cols] + \
           [F.when(F.col(f"_{c}_raw").isNotNull() & F.col(f"_{c}").isNull(), F.lit(f"uncastable_{c}")) for c in duration_cols] + [
    F.when(F.col("answered") & F.col("abandoned"), F.lit("answered_and_abandoned")),
    F.when((F.col("contact_type") == "inbound") & F.col("_wait_time_s").isNull(), F.lit("inbound_missing_wait")),
    F.when((F.col("contact_type") == "inbound") & F.col("within_sl_source").isNotNull() & F.col("_wait_time_s").isNotNull()
           & (F.col("within_sl_source") != (F.col("_wait_time_s") <= SL_THRESHOLD_S)), F.lit("sl_flag_disagrees_with_wait")),
]
checked = (typed
    .withColumn("dq_reason", dq_reason)
    .withColumn("dq_warnings", F.filter(F.array(*warnings), lambda x: x.isNotNull()))
    .select("*", *[F.when(F.col(f"_{c}") >= 0, F.col(f"_{c}")).alias(c) for c in duration_cols]))

# COMMAND ----------

(checked.where("dq_reason IS NOT NULL")
 .select("_source_record_key", "dq_reason", "contact_id", "contact_type", F.col("_started_at_raw").alias("started_at"), "_raw", "_source_file",
         F.col("_api_page").cast("string").alias("_api_page"), F.col("_bronze_ingested_at").alias("_ingested_at"),
         F.current_timestamp().alias("_quarantined_at"))
 .createOrReplaceTempView("_rejected"))
spark.sql(f"""MERGE INTO {QUARANTINE} t USING _rejected s ON t._source_record_key = s._source_record_key
              WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------

# MAGIC %md ### Deduplicate (latest copy wins) and merge

# COMMAND ----------

cols = ["contact_id", "interaction_id", "contact_type", "queue", "phone_number", "started_at",
        "wait_time_s", "answered", "abandoned", "talk_time_s", "hold_time_s", "acw_time_s",
        "within_sl_source", "disposition_code", "dq_warnings", "_api_page", "_bronze_ingested_at", "_source_record_key"]

latest = (checked.where("dq_reason IS NULL")
          .withColumn("_rn", F.row_number().over(Window.partitionBy("contact_id").orderBy(
              F.col("_bronze_ingested_at").desc(), F.col("_api_page").desc_nulls_last(), F.col("_source_record_key").desc())))
          .where("_rn = 1")
          .select(*cols, F.current_timestamp().alias("_silver_updated_at")))
latest.createOrReplaceTempView("_latest")

all_cols = cols + ["_silver_updated_at"]
spark.sql(f"""
MERGE INTO {TARGET} t USING _latest s ON t.contact_id = s.contact_id
WHEN MATCHED AND (s._bronze_ingested_at > t._bronze_ingested_at
                  OR (s._bronze_ingested_at = t._bronze_ingested_at AND s._api_page > t._api_page))
  THEN UPDATE SET {", ".join(f"{c} = s.{c}" for c in all_cols)}
WHEN NOT MATCHED THEN INSERT ({", ".join(all_cols)}) VALUES ({", ".join(f"s.{c}" for c in all_cols)})
""")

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

display(spark.sql(f"SELECT contact_type, queue, count(*) AS contacts FROM {TARGET} GROUP BY 1, 2 ORDER BY 1, 2"))
display(spark.sql(f"SELECT contact_id, dq_warnings FROM {TARGET} WHERE size(dq_warnings) > 0"))
