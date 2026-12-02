# Databricks notebook source
# MAGIC %md
# MAGIC # Data quality – check register and circuit breaker (Exercise A4)
# MAGIC
# MAGIC The checks are **enforced** inside each Silver notebook, at the point where the data is shaped.
# MAGIC This notebook **measures** every check after Silver has run, appends the results to
# MAGIC `silver.dq_results` (a history for trend and freshness dashboards), and **stops the pipeline before Gold**
# MAGIC if a blocking threshold is breached. Publishing stale but correct numbers beats publishing fresh but wrong ones.
# MAGIC
# MAGIC | Action | When it is used |
# MAGIC |---|---|
# MAGIC | **Drop** | The row adds no information (an exact or superseded duplicate). Nothing is lost. |
# MAGIC | **Quarantine** | The row cannot be used safely (no key, impossible value). Kept in a `_quarantine` table with a reason, for fixing and replaying. |
# MAGIC | **Warn** | The row is usable and excluding it would distort metrics. Kept, flagged, and if necessary the single bad field is nulled. |

# COMMAND ----------

dbutils.widgets.text("catalog", "kl_dev")
CATALOG = dbutils.widgets.get("catalog")
B, S = f"{CATALOG}.bronze", f"{CATALOG}.silver"
RESULTS = f"{S}.dq_results"

# (check, table, action, failing-row SQL, total-row SQL, max fail rate before the run is blocked, rationale)
CHECKS = [
  ("session_id not null", "sessions", "quarantine",
   f"SELECT count(*) FROM {S}.sessions_quarantine WHERE dq_reason = 'null_session_id'",
   f"SELECT count(*) FROM {B}.sessions_cdc", 0.05,
   "A CDC event without its key cannot be applied to any session"),
  ("status in valid set (after normalising)", "sessions", "quarantine",
   f"SELECT count(*) FROM {S}.sessions_quarantine WHERE dq_reason = 'invalid_status'",
   f"SELECT count(*) FROM {B}.sessions_cdc", 0.05,
   "Known variants such as 'no show' are mapped first. A truly unknown status cannot be counted in booked/attended/no-show"),
  ("scheduled_start not > 365 days after event", "sessions", "quarantine",
   f"SELECT count(*) FROM {S}.sessions_quarantine WHERE dq_reason = 'scheduled_start_far_future'",
   f"SELECT count(*) FROM {B}.sessions_cdc", 0.05,
   "A 2062 booking is almost certainly a typo for 2026. Loading it would invent a future booking and stretch dim_date"),
  ("CDC event not duplicated", "sessions", "drop",
   f"SELECT count(*) - count(DISTINCT session_id, lsn) FROM {B}.sessions_cdc WHERE session_id IS NOT NULL",
   f"SELECT count(*) FROM {B}.sessions_cdc", None,
   "Identical (session_id, lsn) events carry no new information"),
  ("session learner exists in learners", "sessions", "warn",
   f"""SELECT count(*) FROM {S}.sessions_current s
       WHERE NOT EXISTS (SELECT 1 FROM {S}.learners l WHERE l.learner_id = s.learner_id)""",
   f"SELECT count(*) FROM {S}.sessions_current", 0.05,
   "Kept: the learner record may arrive late. Gold maps it to an 'Unknown learner' member so the session still counts"),
  ("learner_ref passes Mod-11", "learners", "warn",
   f"SELECT count_if(learner_ref_status <> 'valid') FROM {S}.learners WHERE is_current",
   f"SELECT count(*) FROM {S}.learners WHERE is_current", 0.10,
   "Kept with a null token. Dropping the learner would orphan their sessions, which join on learner_id"),
  ("learner row not duplicated", "learners", "drop",
   f"SELECT (SELECT count(*) FROM {B}.learners) - (SELECT count(*) FROM {S}.learners)",
   f"SELECT count(*) FROM {B}.learners", None,
   "Exact duplicates and unchanged re-sends are not new versions"),
  ("contact durations >= 0", "contacts", "warn",
   f"SELECT count_if(exists(dq_warnings, w -> w LIKE 'negative_%')) FROM {S}.contacts",
   f"SELECT count(*) FROM {S}.contacts", 0.05,
   "Only the bad field is nulled. The contact still counts for volume and SL but is excluded from AHT"),
  ("contact not duplicated across pages", "contacts", "drop",
   f"SELECT (SELECT count(*) FROM {B}.contacts) - (SELECT count(*) FROM {S}.contacts)",
   f"SELECT count(*) FROM {B}.contacts", None,
   "Offset-paging overlap. The later copy is kept because it is more complete (it has disposition_code)"),
  ("contact_id and contact_type valid", "contacts", "quarantine",
   f"SELECT count(*) FROM {S}.contacts_quarantine",
   f"SELECT count(*) FROM {B}.contacts", 0.05,
   "Without these a contact cannot be deduplicated or classified as inbound for SL"),
  ("source SL flag agrees with wait_time_s <= 30", "contacts", "warn",
   f"SELECT count_if(array_contains(dq_warnings, 'sl_flag_disagrees_with_wait')) FROM {S}.contacts",
   f"SELECT count(*) FROM {S}.contacts WHERE contact_type = 'inbound'", None,
   "Gold recomputes SL from wait_time_s, so a disagreement is monitored rather than trusted"),
]

# COMMAND ----------

import datetime
from pyspark.sql import Row

run_ts = datetime.datetime.now(datetime.timezone.utc)
rows = []
for name, table, action, fail_sql, total_sql, max_rate, why in CHECKS:
    failed = spark.sql(fail_sql).first()[0] or 0
    total = spark.sql(total_sql).first()[0] or 0
    rate = (failed / total) if total else 0.0
    blocked = max_rate is not None and rate > max_rate
    rows.append(Row(run_ts=run_ts, check_name=name, table_name=table, action=action, failed_rows=int(failed),
                    total_rows=int(total), fail_rate=round(rate, 4), max_fail_rate=max_rate,
                    status="BLOCK" if blocked else ("PASS" if failed == 0 else "HANDLED"), rationale=why))

results = spark.createDataFrame(rows, """run_ts TIMESTAMP, check_name STRING, table_name STRING, action STRING,
    failed_rows INT, total_rows INT, fail_rate DOUBLE, max_fail_rate DOUBLE, status STRING, rationale STRING""")
results.write.mode("append").saveAsTable(RESULTS)
display(results.drop("run_ts"))

# COMMAND ----------

blocking = [r.check_name for r in rows if r.status == "BLOCK"]
if blocking:
    # Failing the task stops the downstream Gold task in the job; job alerting notifies the on-call engineer
    raise Exception(f"Data quality circuit breaker tripped: {blocking}")
print("Data quality gate passed: Gold can be published.")
