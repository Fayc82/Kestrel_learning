# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Silver – sessions (current state from MySQL CDC)
# MAGIC
# MAGIC **Output**
# MAGIC * `silver.sessions`: one row per `session_id`, including **tombstones** (`is_deleted = true`) for deleted sessions.
# MAGIC * `silver.sessions_current`: view of live sessions only (`NOT is_deleted`). This is what Gold reads.
# MAGIC * `silver.sessions_quarantine`: events that cannot be applied safely, with a `dq_reason`.
# MAGIC
# MAGIC **How CDC is applied**
# MAGIC 1. **Order by `lsn`, never by arrival order.** The log sequence number is the database's commit
# MAGIC    order, so the highest `lsn` per session is the truth. Arrival order is irrelevant: in this feed,
# MAGIC    9 sessions have an update that arrives before their create.
# MAGIC 2. **Exact duplicates collapse.** Events are deduplicated on `(session_id, lsn)`.
# MAGIC 3. **An event only wins if it is newer.** The MERGE updates a row only when `incoming.lsn > target._lsn`,
# MAGIC    so a late, older event can never overwrite newer state.
# MAGIC 4. **Deletes are soft (tombstones).** If deletes physically removed the row, a late-arriving older
# MAGIC    `u` event for that session would find no match and re-insert it, resurrecting a deleted
# MAGIC    session. Keeping the tombstone and its `lsn` blocks that.
# MAGIC 5. **Idempotent.** Re-processing the same events changes nothing, because equal `lsn` is a no-op.
# MAGIC    The watermark is only an efficiency; correctness does not depend on it.
# MAGIC
# MAGIC Assumption: `c` and `u` events carry the full row image (true for this feed). Delete events carry the key only.
# MAGIC
# MAGIC Production equivalent: a declarative pipeline using `AUTO CDC` (formerly `APPLY CHANGES INTO`)
# MAGIC with `KEYS (session_id) SEQUENCE BY lsn APPLY AS DELETE WHEN op = 'd'`. It implements the same
# MAGIC semantics, including tombstone retention for out-of-order deletes. It is written out by hand
# MAGIC here so the logic is visible and testable.

# COMMAND ----------

from pyspark.sql import functions as F, Window

spark.conf.set("spark.sql.session.timeZone", "UTC")

dbutils.widgets.text("catalog", "kl_dev")
dbutils.widgets.text("bronze_table", "")      # override for tests
dbutils.widgets.text("silver_schema", "silver")
dbutils.widgets.dropdown("full_refresh", "false", ["false", "true"])

CATALOG = dbutils.widgets.get("catalog")
SOURCE = dbutils.widgets.get("bronze_table") or f"{CATALOG}.bronze.sessions_cdc"
SILVER = f"{CATALOG}.{dbutils.widgets.get('silver_schema')}"
FULL_REFRESH = dbutils.widgets.get("full_refresh") == "true"

TARGET = f"{SILVER}.sessions"
QUARANTINE = f"{SILVER}.sessions_quarantine"
STATE = f"{SILVER}._pipeline_state"
PIPELINE = "silver_sessions"

VALID_PROGRAMMES = ["Maths", "English", "Exam Prep"]
MAX_DAYS_AHEAD = 365  # a session booked more than a year after the booking event is treated as a data error

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET} (
  session_id          STRING NOT NULL,
  learner_id          STRING,
  tutor_id            STRING,
  programme           STRING,
  scheduled_start     TIMESTAMP COMMENT 'UTC',
  status              STRING    COMMENT 'Booked | Attended | No-show | Cancelled',
  is_deleted          BOOLEAN   COMMENT 'Tombstone: session deleted at source',
  _lsn                BIGINT    COMMENT 'LSN of the event that produced this state',
  _event_ts           TIMESTAMP,
  _last_op            STRING,
  _source_record_key  STRING    COMMENT 'Bronze _record_key of the winning event (lineage)',
  _silver_updated_at  TIMESTAMP
) COMMENT 'Current state of each tutoring session, built from CDC. Includes tombstones; use sessions_current for live rows.'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {QUARANTINE} (
  _source_record_key STRING, dq_reason STRING,
  op STRING, session_id STRING, learner_id STRING, tutor_id STRING, programme STRING,
  scheduled_start STRING, status STRING, event_ts STRING, lsn STRING,
  _raw STRING, _source_file STRING, _source_row_number INT, _ingested_at TIMESTAMP,
  _quarantined_at TIMESTAMP
) COMMENT 'CDC events rejected from silver.sessions, kept for investigation and replay'
""")

spark.sql(f"CREATE TABLE IF NOT EXISTS {STATE} (pipeline STRING, bronze_watermark TIMESTAMP, updated_at TIMESTAMP)")

spark.sql(f"""
CREATE OR REPLACE VIEW {SILVER}.sessions_current
COMMENT 'Live sessions only (tombstones removed)'
AS SELECT session_id, learner_id, tutor_id, programme, scheduled_start, status, _lsn, _event_ts
   FROM {TARGET} WHERE NOT is_deleted
""")

# COMMAND ----------

# MAGIC %md ### 1. Read new Bronze events (incremental by watermark)

# COMMAND ----------

watermark = None if FULL_REFRESH else spark.sql(
    f"SELECT max(bronze_watermark) AS w FROM {STATE} WHERE pipeline = '{PIPELINE}'").first().w

bronze = spark.table(SOURCE)
# >= (not >) so a batch that shares the watermark timestamp is never skipped; re-processing is harmless
increment = bronze if watermark is None else bronze.where(F.col("_ingested_at") >= F.lit(watermark))
print(f"source={SOURCE} watermark={watermark} events_in_increment={increment.count()}")

# COMMAND ----------

# MAGIC %md ### 2. Type, normalise and apply quality rules

# COMMAND ----------

status_canonical = F.expr(r"""
  CASE regexp_replace(lower(trim(status)), '[\\s_-]+', ' ')
    WHEN 'booked'    THEN 'Booked'
    WHEN 'attended'  THEN 'Attended'
    WHEN 'no show'   THEN 'No-show'
    WHEN 'cancelled' THEN 'Cancelled'
    WHEN 'canceled'  THEN 'Cancelled'
  END""")

typed = increment.select(
    F.lower(F.trim("op")).alias("op"),
    F.nullif(F.trim("session_id"), F.lit("")).alias("session_id"),
    F.trim("learner_id").alias("learner_id"),
    F.trim("tutor_id").alias("tutor_id"),
    F.trim("programme").alias("programme"),
    F.expr("try_to_timestamp(scheduled_start)").alias("scheduled_start_ts"),
    status_canonical.alias("status_canonical"),
    F.expr("try_to_timestamp(event_ts)").alias("event_ts_ts"),
    F.expr("try_cast(lsn AS BIGINT)").alias("lsn_num"),
    # keep the raw values for quarantine and lineage
    "scheduled_start", "status", "event_ts", "lsn", "_is_malformed",
    F.col("_record_key").alias("_source_record_key"),
    "_raw", "_source_file", "_source_row_number", "_ingested_at",
)

is_change = F.col("op").isin("c", "u")
dq_reason = (
    F.when(F.col("_is_malformed"), "malformed_json")
     .when(F.col("session_id").isNull(), "null_session_id")
     .when(~F.col("op").isin("c", "u", "d") | F.col("op").isNull(), "invalid_op")
     .when(F.col("lsn_num").isNull(), "invalid_lsn")
     .when(is_change & F.col("status_canonical").isNull(), "invalid_status")
     .when(is_change & ~F.col("programme").isin(*VALID_PROGRAMMES), "invalid_programme")
     .when(is_change & F.col("scheduled_start_ts").isNull(), "invalid_scheduled_start")
     .when(is_change & (F.col("scheduled_start_ts") >
                        F.col("event_ts_ts") + F.expr(f"INTERVAL {MAX_DAYS_AHEAD} DAYS")),
           "scheduled_start_far_future")
)
checked = typed.withColumn("dq_reason", dq_reason)

# COMMAND ----------

# MAGIC %md ### 3. Quarantine rejected events (idempotent on the Bronze record key)

# COMMAND ----------

(checked.where("dq_reason IS NOT NULL")
 .select("_source_record_key", "dq_reason", "op", "session_id", "learner_id", "tutor_id", "programme",
         "scheduled_start", "status", "event_ts", "lsn", "_raw", "_source_file",
         F.col("_source_row_number").cast("int").alias("_source_row_number"), "_ingested_at",
         F.current_timestamp().alias("_quarantined_at"))
 .createOrReplaceTempView("_rejected"))

spark.sql(f"""
  MERGE INTO {QUARANTINE} t USING _rejected s
  ON t._source_record_key = s._source_record_key
  WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

# MAGIC %md ### 4. Deduplicate and take the latest event per session

# COMMAND ----------

valid = checked.where("dq_reason IS NULL")

# Same (session_id, lsn) delivered more than once: identical events collapse to one.
# Same lsn with *different* content would be a source defect, so surface it instead of silently picking one.
conflicts = (valid.groupBy("session_id", "lsn_num")
             .agg(F.countDistinct("op", "status_canonical", "scheduled_start_ts", "learner_id",
                                  "tutor_id", "programme").alias("variants"))
             .where("variants > 1").count())
if conflicts:
    print(f"WARNING: {conflicts} (session_id, lsn) pairs have conflicting payloads; latest-ingested wins")

latest = (valid
          .withColumn("_rn", F.row_number().over(
              Window.partitionBy("session_id")
                    .orderBy(F.col("lsn_num").desc(), F.col("_ingested_at").desc(),
                             F.col("_source_row_number").desc())))
          .where("_rn = 1")
          .select("session_id", "op", "learner_id", "tutor_id", "programme",
                  F.col("scheduled_start_ts").alias("scheduled_start"),
                  F.col("status_canonical").alias("status"),
                  F.col("lsn_num").alias("lsn"),
                  F.col("event_ts_ts").alias("event_ts"),
                  "_source_record_key"))
latest.createOrReplaceTempView("_latest")

# COMMAND ----------

# MAGIC %md ### 5. Apply to the current-state table

# COMMAND ----------

keep_on_delete = lambda c: f"{c} = CASE WHEN s.op = 'd' THEN t.{c} ELSE s.{c} END"  # tombstone keeps last known attributes

spark.sql(f"""
MERGE INTO {TARGET} t
USING _latest s
ON t.session_id = s.session_id
WHEN MATCHED AND s.lsn > t._lsn THEN UPDATE SET
  {keep_on_delete('learner_id')},
  {keep_on_delete('tutor_id')},
  {keep_on_delete('programme')},
  {keep_on_delete('scheduled_start')},
  {keep_on_delete('status')},
  is_deleted         = (s.op = 'd'),
  _lsn               = s.lsn,
  _event_ts          = s.event_ts,
  _last_op           = s.op,
  _source_record_key = s._source_record_key,
  _silver_updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
  session_id, learner_id, tutor_id, programme, scheduled_start, status,
  is_deleted, _lsn, _event_ts, _last_op, _source_record_key, _silver_updated_at
) VALUES (
  s.session_id, s.learner_id, s.tutor_id, s.programme, s.scheduled_start, s.status,
  s.op = 'd', s.lsn, s.event_ts, s.op, s._source_record_key, current_timestamp()
)
""")

# COMMAND ----------

# MAGIC %md ### 6. Advance the watermark and report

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
                            VALUES (s.pipeline, s.bronze_watermark, current_timestamp())
    """)

display(spark.sql(f"""
  SELECT count(*) AS sessions_incl_tombstones,
         count_if(is_deleted) AS tombstones,
         count_if(NOT is_deleted) AS current_sessions
  FROM {TARGET}"""))
display(spark.sql(f"SELECT status, count(*) AS n FROM {SILVER}.sessions_current GROUP BY status ORDER BY status"))
display(spark.sql(f"SELECT dq_reason, count(*) AS n FROM {QUARANTINE} GROUP BY dq_reason"))