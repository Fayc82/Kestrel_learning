# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Silver sessions – tests
# MAGIC Run after `src/silver/02_silver_sessions`. Prints PASS/FAIL for each check and fails if any check fails.
# MAGIC
# MAGIC | # | Test | Proves |
# MAGIC |---|---|---|
# MAGIC | 1 | Totals and status mix match counts derived independently from the raw file | Correct CDC application |
# MAGIC | 2 | Named edge cases (create after cancel, deletes, `no show`, far future) | Each data issue is handled as designed |
# MAGIC | 3 | Re-run → identical table | Idempotent |
# MAGIC | 4 | Late, older update arrives after a delete → session stays deleted | Tombstones work |
# MAGIC | 5 | Events split into two batches, newest first → same result as one batch | Order-independent across batches |

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "kl_dev")
CATALOG = dbutils.widgets.get("catalog")
SILVER = f"{CATALOG}.silver"
BRONZE_TABLE = f"{CATALOG}.bronze.sessions_cdc"
NOTEBOOK = "../src/silver/02_silver_sessions"
SCRATCH = "test_scratch"

results = []
def check(name, condition, detail=""):
    results.append((name, bool(condition)))
    print(f"{'PASS' if condition else 'FAIL'}  {name}  {detail}")

def one(sql):
    return spark.sql(sql).first()[0]

# Order-insensitive fingerprint of the business content (excludes the _silver_updated_at audit column)
def fingerprint(table):
    return one(f"""SELECT concat(count(*), ':', sum(hash(session_id, learner_id, tutor_id, programme,
                    scheduled_start, status, is_deleted, _lsn)))  FROM {table}""")

# COMMAND ----------

# 1. Totals, derived independently in Python from sessions_cdc.jsonl
check("sessions incl. tombstones = 123", one(f"SELECT count(*) FROM {SILVER}.sessions") == 123)
check("tombstones = 3", one(f"SELECT count_if(is_deleted) FROM {SILVER}.sessions") == 3)
check("current sessions = 120", one(f"SELECT count(*) FROM {SILVER}.sessions_current") == 120)
check("session_id unique", one(f"SELECT count(*) - count(DISTINCT session_id) FROM {SILVER}.sessions") == 0)

mix = {r.status: r.n for r in spark.sql(f"SELECT status, count(*) n FROM {SILVER}.sessions_current GROUP BY 1").collect()}
check("status mix", mix == {"Attended": 76, "No-show": 18, "Booked": 15, "Cancelled": 11}, str(mix))

q = {r.dq_reason: r.n for r in spark.sql(f"SELECT dq_reason, count(*) n FROM {SILVER}.sessions_quarantine GROUP BY 1").collect()}
check("quarantine = 1 null key + 1 far future", q == {"null_session_id": 1, "scheduled_start_far_future": 1}, str(q))

# COMMAND ----------

# 2. Edge cases
def state(sid):
    r = spark.sql(f"SELECT status, is_deleted, _lsn FROM {SILVER}.sessions WHERE session_id = '{sid}'").first()
    return None if r is None else (r.status, r.is_deleted, r._lsn)

check("S00109 create arrived after its cancel -> Cancelled", state("S00109") == ("Cancelled", False, 100434), str(state("S00109")))
check("S00067 update arrived before create -> Attended", state("S00067") == ("Attended", False, 100833), str(state("S00067")))
check("S00060 attended then deleted -> tombstone", state("S00060") is not None and state("S00060")[1] is True, str(state("S00060")))
check("S00065 and S00091 deleted",
      one(f"SELECT count(*) FROM {SILVER}.sessions_current WHERE session_id IN ('S00065','S00091')") == 0)
check("S00043 'no show' normalised", state("S00043") == ("No-show", False, 101652), str(state("S00043")))
check("S00124 (2062 date) not loaded", state("S00124") is None)
check("no NULL status in current sessions", one(f"SELECT count_if(status IS NULL) FROM {SILVER}.sessions_current") == 0)

# COMMAND ----------

# 3. Idempotency: run again with no new Bronze data, then with a full refresh
before = fingerprint(f"{SILVER}.sessions")
dbutils.notebook.run(NOTEBOOK, 600, {"catalog": CATALOG})
dbutils.notebook.run(NOTEBOOK, 600, {"catalog": CATALOG, "full_refresh": "true"})
after = fingerprint(f"{SILVER}.sessions")
check("re-run and full refresh leave table unchanged", before == after, f"{before} vs {after}")

# COMMAND ----------

# 4 & 5 run in a scratch schema so the real tables are never touched
spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCRATCH} CASCADE")
spark.sql(f"CREATE SCHEMA {CATALOG}.{SCRATCH}")
scratch_bronze = f"{CATALOG}.{SCRATCH}.bronze_sessions_cdc"
median_lsn = one(f"SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY cast(lsn AS BIGINT)) FROM {BRONZE_TABLE}")

try:
    # 5. Batch 1 = the NEWER half of the log only
    spark.sql(f"""CREATE TABLE {scratch_bronze} AS
                  SELECT * FROM {BRONZE_TABLE} WHERE cast(lsn AS BIGINT) >= {median_lsn} OR lsn IS NULL""")
    run_args = {"catalog": CATALOG, "bronze_table": scratch_bronze, "silver_schema": SCRATCH}
    dbutils.notebook.run(NOTEBOOK, 600, run_args)

    # Batch 2 = the OLDER half, arriving later (fresh _ingested_at)
    (spark.table(BRONZE_TABLE).where(F.col("lsn").cast("bigint") < median_lsn)
     .withColumn("_ingested_at", F.current_timestamp())
     .write.mode("append").saveAsTable(scratch_bronze))
    dbutils.notebook.run(NOTEBOOK, 600, run_args)
    check("newest-first in two batches == single batch",
          fingerprint(f"{CATALOG}.{SCRATCH}.sessions") == fingerprint(f"{SILVER}.sessions"))

    # 4. A late, OLDER update for S00060 arrives after its delete (delete lsn 101092)
    (spark.table(BRONZE_TABLE).where("session_id = 'S00060' AND op = 'c'")
     .withColumn("op", F.lit("u")).withColumn("status", F.lit("Attended")).withColumn("lsn", F.lit("101000"))
     .withColumn("_record_key", F.lit("test-late-event")).withColumn("_ingested_at", F.current_timestamp())
     .write.mode("append").saveAsTable(scratch_bronze))
    dbutils.notebook.run(NOTEBOOK, 600, run_args)
    resurrected = one(f"SELECT count(*) FROM {CATALOG}.{SCRATCH}.sessions_current WHERE session_id = 'S00060'")
    check("late older event does not resurrect a deleted session", resurrected == 0)
finally:
    spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCRATCH} CASCADE")

# COMMAND ----------

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
assert not failed, f"Failed: {failed}"