# Databricks notebook source
# MAGIC %md
# MAGIC # Gold – star schema and daily operational metrics (Exercise A5)
# MAGIC
# MAGIC ```
# MAGIC                 dim_date
# MAGIC                /        \
# MAGIC   fact_session          fact_contact
# MAGIC                \        /
# MAGIC               dim_learner  (SCD2, pseudonymised)
# MAGIC ```
# MAGIC * **fact_session**: one row per live session (deleted sessions excluded). Dated by the **UK local** date of `scheduled_start`.
# MAGIC * **fact_contact**: one row per contact leg (a transfer to Escalations is a second leg). Dated by the UK local date of `started_at`.
# MAGIC   Linked to a learner by guardian phone number, which is how the Operations team relates calls to tutoring.
# MAGIC * **dim_learner**: one row per learner version, joined **as at** the event time, so a session reports the
# MAGIC   learner's details as they were then. No names, date of birth, full postcode or phone (data minimisation).
# MAGIC   `learner_ref_token` is the pseudonymised national reference. Special members: `-1` Unknown learner,
# MAGIC   `-2` Multiple learners (a phone shared by siblings).
# MAGIC * **dim_date**: a calendar spanning every fact date, padded to whole years.
# MAGIC * **daily_programme_metrics** and **daily_queue_metrics**: the Operations view.
# MAGIC
# MAGIC **UK local time:** `from_utc_timestamp(ts, 'Europe/London')` applies GMT/BST correctly, including the 25 Oct 2026 change.
# MAGIC
# MAGIC **Rebuild strategy:** each table is rebuilt with `CREATE OR REPLACE TABLE … AS`, which is atomic in Delta: readers
# MAGIC see the old or the new version, never half of one. It's idempotent, and history is kept for time travel. Surrogate
# MAGIC keys are deterministic hashes, so they stay stable across rebuilds. At scale I'd switch the facts to incremental
# MAGIC MERGE by affected date, or to materialized views in a declarative pipeline.

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")
dbutils.widgets.text("catalog", "kl_dev")
CATALOG = dbutils.widgets.get("catalog")
S, G = f"{CATALOG}.silver", f"{CATALOG}.gold"
TZ = "Europe/London"
SL_THRESHOLD_S = 30
SHORT_ABANDON_S = 10

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {G}")
uk = lambda col: f"cast(from_utc_timestamp({col}, '{TZ}') AS TIMESTAMP_NTZ)"

# COMMAND ----------

# MAGIC %md ### dim_learner

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.dim_learner
COMMENT 'Learner dimension (SCD2). Pseudonymised: no names, DOB, full postcode or phone. Join facts as at event time.'
AS
SELECT xxhash64(learner_id, valid_from)                AS learner_sk,
       'learner'                                        AS member_type,
       learner_id,
       learner_ref_token,
       learner_ref_status,
       regexp_extract(postcode, '^(\\\\S+)', 1)          AS postcode_district,
       school_code,
       valid_from, valid_to, is_current
FROM {S}.learners
UNION ALL
SELECT -1, 'unknown',  NULL, NULL, NULL, NULL, NULL, TIMESTAMP'1900-01-01', TIMESTAMP'9999-12-31', true
UNION ALL
SELECT -2, 'multiple', NULL, NULL, NULL, NULL, NULL, TIMESTAMP'1900-01-01', TIMESTAMP'9999-12-31', true
""")

# COMMAND ----------

# MAGIC %md ### fact_session

# COMMAND ----------

# As-at join: the learner version valid at scheduled_start. If none covers it (the session is earlier than the
# learner's first record), fall back to the earliest version rather than losing the learner.
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.fact_session
COMMENT 'One row per live tutoring session. Dated by UK local scheduled date.'
AS
WITH s AS (
  SELECT *, {uk('scheduled_start')} AS scheduled_start_uk FROM {S}.sessions_current
),
learner_version AS (
  SELECT s.session_id, d.learner_sk,
         row_number() OVER (PARTITION BY s.session_id
                            ORDER BY CASE WHEN s.scheduled_start >= d.valid_from AND s.scheduled_start < d.valid_to
                                          THEN 0 ELSE 1 END, d.valid_from) AS rn
  FROM s JOIN {G}.dim_learner d ON d.learner_id = s.learner_id
)
SELECT s.session_id,
       cast(date_format(s.scheduled_start_uk, 'yyyyMMdd') AS INT) AS session_date_key,
       coalesce(lv.learner_sk, -1)                                AS learner_sk,
       s.tutor_id,
       s.programme,
       s.status,
       s.scheduled_start                                          AS scheduled_start_utc,
       s.scheduled_start_uk,
       CASE WHEN s.status <> 'Cancelled' THEN 1 ELSE 0 END        AS is_booked,
       CASE WHEN s.status = 'Attended'   THEN 1 ELSE 0 END        AS is_attended,
       CASE WHEN s.status = 'No-show'    THEN 1 ELSE 0 END        AS is_no_show,
       CASE WHEN s.status = 'Cancelled'  THEN 1 ELSE 0 END        AS is_cancelled
FROM s LEFT JOIN learner_version lv ON lv.session_id = s.session_id AND lv.rn = 1
""")

# COMMAND ----------

# MAGIC %md ### fact_contact

# COMMAND ----------

# Phone -> learner: exactly one learner = link; several learners (siblings) = -2; none = -1.
# The phone number itself does not reach Gold.
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.fact_contact
COMMENT 'One row per contact-centre contact leg. Dated by UK local start date. SL and AHT inputs precomputed.'
AS
WITH c AS (
  SELECT *, {uk('started_at')} AS started_at_uk FROM {S}.contacts
),
phone_owner AS (
  SELECT guardian_phone, count(DISTINCT learner_id) AS learners, min(learner_id) AS learner_id
  FROM {S}.learners GROUP BY guardian_phone
),
learner_version AS (
  SELECT c.contact_id, d.learner_sk,
         row_number() OVER (PARTITION BY c.contact_id
                            ORDER BY CASE WHEN c.started_at >= d.valid_from AND c.started_at < d.valid_to
                                          THEN 0 ELSE 1 END, d.valid_from) AS rn
  FROM c JOIN phone_owner p ON p.guardian_phone = c.phone_number AND p.learners = 1
         JOIN {G}.dim_learner d ON d.learner_id = p.learner_id
)
SELECT c.contact_id,
       c.interaction_id,
       cast(date_format(c.started_at_uk, 'yyyyMMdd') AS INT)       AS contact_date_key,
       CASE WHEN lv.learner_sk IS NOT NULL THEN lv.learner_sk
            WHEN p.learners > 1 THEN -2 ELSE -1 END                AS learner_sk,
       c.queue,
       c.contact_type,
       c.started_at                                                AS started_at_utc,
       c.started_at_uk,
       c.wait_time_s, c.answered, c.abandoned,
       c.talk_time_s, c.hold_time_s, c.acw_time_s,
       -- Handle time = talk + hold + ACW, only when the contact was handled and all three parts are valid
       CASE WHEN c.answered THEN c.talk_time_s + c.hold_time_s + c.acw_time_s END AS handle_time_s,
       (c.contact_type = 'inbound')                                AS is_inbound,
       (c.contact_type = 'inbound' AND c.answered  AND c.wait_time_s <= {SL_THRESHOLD_S})  AS is_answered_within_sl,
       (c.contact_type = 'inbound' AND c.abandoned AND c.wait_time_s <  {SHORT_ABANDON_S}) AS is_abandoned_short,
       c.disposition_code,
       size(c.dq_warnings) > 0                                     AS has_dq_warning
FROM c
LEFT JOIN phone_owner p      ON p.guardian_phone = c.phone_number
LEFT JOIN learner_version lv ON lv.contact_id = c.contact_id AND lv.rn = 1
""")

# COMMAND ----------

# MAGIC %md ### dim_date (built after the facts so it always covers them)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.dim_date
COMMENT 'Calendar dimension (UK local dates)'
AS
WITH bounds AS (
  SELECT make_date(year(min(d)), 1, 1) AS lo, make_date(year(max(d)), 12, 31) AS hi
  FROM (SELECT to_date(scheduled_start_uk) AS d FROM {G}.fact_session
        UNION ALL SELECT to_date(started_at_uk) FROM {G}.fact_contact) AS all_dates
)
SELECT cast(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
       d                                       AS date,
       year(d)                                 AS year,
       quarter(d)                              AS quarter,
       month(d)                                AS month,
       date_format(d, 'MMMM')                  AS month_name,
       weekofyear(d)                           AS iso_week,
       dayofmonth(d)                           AS day_of_month,
       ((dayofweek(d) + 5) % 7) + 1            AS day_of_week_iso,   -- 1 = Monday
       date_format(d, 'EEEE')                  AS day_name,
       dayofweek(d) IN (1, 7)                  AS is_weekend
FROM bounds LATERAL VIEW explode(sequence(lo, hi, INTERVAL 1 DAY)) days AS d
""")

# COMMAND ----------

# MAGIC %md ### Daily metrics
# MAGIC * **Booked** = sessions scheduled that day that were not cancelled (sessions expected to take place).
# MAGIC   Cancelled is shown separately.
# MAGIC * **No-show rate** = no-show / (attended + no-show), i.e. over sessions whose outcome is known. Sessions still
# MAGIC   `Booked` (future, or not yet updated) are left out so they don't dilute the rate.
# MAGIC * **Service Level** = (answered ≤ 30 s + abandoned < 10 s) / (inbound − abandoned < 10 s), as specified.
# MAGIC   Inbound only. It is recomputed from `wait_time_s` rather than taken from the source flag.
# MAGIC * **Average handle time** = mean of talk + hold + ACW over answered inbound contacts whose three parts are all valid.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.daily_programme_metrics
COMMENT 'Sessions by UK local day and programme'
AS
SELECT d.date AS session_date, f.programme,
       sum(f.is_booked)    AS sessions_booked,
       sum(f.is_attended)  AS sessions_attended,
       sum(f.is_no_show)   AS sessions_no_show,
       sum(f.is_cancelled) AS sessions_cancelled,
       round(try_divide(sum(f.is_no_show), sum(f.is_attended) + sum(f.is_no_show)), 4) AS no_show_rate
FROM {G}.fact_session f JOIN {G}.dim_date d ON d.date_key = f.session_date_key
GROUP BY d.date, f.programme
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.daily_queue_metrics
COMMENT 'Inbound contact-centre performance by UK local day and queue. SL threshold 30s.'
AS
SELECT d.date AS contact_date, f.queue,
       count(*)                          AS inbound_contacts,
       count_if(f.answered)              AS answered_contacts,
       count_if(f.is_answered_within_sl) AS answered_within_sl,
       count_if(f.abandoned)             AS abandoned_contacts,
       count_if(f.is_abandoned_short)    AS abandoned_lt_10s,
       round(try_divide(count_if(f.is_answered_within_sl) + count_if(f.is_abandoned_short),
                        count(*) - count_if(f.is_abandoned_short)), 4) AS service_level,
       round(avg(CASE WHEN f.answered THEN f.handle_time_s END), 1)    AS avg_handle_time_s,
       count_if(f.answered AND f.handle_time_s IS NULL)                AS answered_excluded_from_aht
FROM {G}.fact_contact f JOIN {G}.dim_date d ON d.date_key = f.contact_date_key
WHERE f.is_inbound
GROUP BY d.date, f.queue
""")

# COMMAND ----------

for t in ["dim_learner", "dim_date", "fact_session", "fact_contact", "daily_programme_metrics", "daily_queue_metrics"]:
    print(f"{t:26s} {spark.table(f'{G}.{t}').count():>6} rows")

display(spark.sql(f"""
  SELECT programme, sum(sessions_booked) booked, sum(sessions_attended) attended, sum(sessions_no_show) no_show,
         round(try_divide(sum(sessions_no_show), sum(sessions_attended) + sum(sessions_no_show)), 4) AS no_show_rate
  FROM {G}.daily_programme_metrics GROUP BY programme ORDER BY programme"""))
display(spark.sql(f"SELECT * FROM {G}.daily_queue_metrics ORDER BY contact_date, queue"))
