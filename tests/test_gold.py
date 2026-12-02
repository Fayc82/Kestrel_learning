# Databricks notebook source
# MAGIC %md
# MAGIC # Gold – tests
# MAGIC Run after `src/gold/06_gold`. Every expected number was derived independently from the raw files in Python.
# MAGIC
# MAGIC | # | Test | Proves |
# MAGIC |---|---|---|
# MAGIC | 1 | Row counts reconcile to Silver | Nothing lost between layers |
# MAGIC | 2 | Keys unique, every fact key exists in its dimension | Star schema integrity |
# MAGIC | 3 | Programme and queue totals match expected values | Metric definitions are implemented correctly |
# MAGIC | 4 | GMT/BST conversion around the 25 Oct 2026 clock change | UK local days are correct |
# MAGIC | 5 | No PII columns in Gold | Data minimisation |
# MAGIC | 6 | Re-run → identical metrics | Idempotent |

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")
dbutils.widgets.text("catalog", "kl_dev")
CATALOG = dbutils.widgets.get("catalog")
S, G = f"{CATALOG}.silver", f"{CATALOG}.gold"

results = []
def check(name, condition, detail=""):
    results.append((name, bool(condition)))
    print(f"{'PASS' if condition else 'FAIL'}  {name}  {detail}")

def one(sql):
    return spark.sql(sql).first()[0]

# COMMAND ----------

# 1. Reconciliation Silver -> Gold
check("fact_session = sessions_current (120)",
      one(f"SELECT count(*) FROM {G}.fact_session") == one(f"SELECT count(*) FROM {S}.sessions_current") == 120)
check("fact_contact = silver contacts (112)",
      one(f"SELECT count(*) FROM {G}.fact_contact") == one(f"SELECT count(*) FROM {S}.contacts") == 112)
check("dim_learner = 66 versions + 2 special members", one(f"SELECT count(*) FROM {G}.dim_learner") == 68)
check("metrics reconcile to facts: sessions",
      one(f"SELECT sum(sessions_booked + sessions_cancelled) FROM {G}.daily_programme_metrics") == 120)
check("metrics reconcile to facts: inbound contacts",
      one(f"SELECT sum(inbound_contacts) FROM {G}.daily_queue_metrics") == 92)

# COMMAND ----------

# 2. Star schema integrity
for t, k in [("dim_learner", "learner_sk"), ("dim_date", "date_key"), ("fact_session", "session_id"), ("fact_contact", "contact_id")]:
    check(f"{t}.{k} unique", one(f"SELECT count(*) - count(DISTINCT {k}) FROM {G}.{t}") == 0)
for f, fk, d, dk in [("fact_session", "session_date_key", "dim_date", "date_key"),
                     ("fact_session", "learner_sk", "dim_learner", "learner_sk"),
                     ("fact_contact", "contact_date_key", "dim_date", "date_key"),
                     ("fact_contact", "learner_sk", "dim_learner", "learner_sk")]:
    orphans = one(f"SELECT count(*) FROM {G}.{f} x LEFT ANTI JOIN {G}.{d} y ON x.{fk} = y.{dk}")
    check(f"{f}.{fk} -> {d}", orphans == 0, f"orphans={orphans}")
check("orphan learner L0999 -> Unknown member",
      one(f"SELECT count_if(learner_sk = -1) FROM {G}.fact_session") == 1)
links = {r.k: r.n for r in spark.sql(f"""SELECT CASE learner_sk WHEN -1 THEN 'unknown' WHEN -2 THEN 'multiple' ELSE 'linked' END k,
                                                count(*) n FROM {G}.fact_contact GROUP BY 1""").collect()}
check("contacts linked by phone: 73 linked / 5 shared phone / 34 unknown",
      links == {"linked": 73, "multiple": 5, "unknown": 34}, str(links))

# COMMAND ----------

# 3. Metric totals (all days), from the raw files
prog = {r.programme: (r.b, r.a, r.n, r.rate) for r in spark.sql(f"""
    SELECT programme, sum(sessions_booked) b, sum(sessions_attended) a, sum(sessions_no_show) n,
           round(sum(sessions_no_show) / (sum(sessions_attended) + sum(sessions_no_show)), 4) rate
    FROM {G}.daily_programme_metrics GROUP BY 1""").collect()}
check("Maths 57 booked / 40 attended / 9 no-show / 0.1837", prog.get("Maths") == (57, 40, 9, 0.1837), str(prog.get("Maths")))
check("English 23 / 16 / 2 / 0.1111", prog.get("English") == (23, 16, 2, 0.1111), str(prog.get("English")))
check("Exam Prep 29 / 20 / 7 / 0.2593", prog.get("Exam Prep") == (29, 20, 7, 0.2593), str(prog.get("Exam Prep")))

queue = {r.queue: (r.inbound, r.sl, r.aht) for r in spark.sql(f"""
    SELECT queue, count(*) inbound,
           round((count_if(is_answered_within_sl) + count_if(is_abandoned_short)) / (count(*) - count_if(is_abandoned_short)), 4) sl,
           round(avg(CASE WHEN answered THEN handle_time_s END), 1) aht
    FROM {G}.fact_contact WHERE is_inbound GROUP BY 1""").collect()}
expected_queue = {"Bookings": (28, 0.7308, 532.7), "Parent Support": (30, 0.72, 513.5),
                  "Tutor Support": (21, 0.8235, 594.1), "Escalations": (13, 0.75, 582.5)}
for q, exp in expected_queue.items():
    check(f"{q}: inbound / SL / AHT = {exp}", queue.get(q) == exp, str(queue.get(q)))
check("CT000044 (negative hold) counted in SL, excluded from AHT",
      one(f"SELECT count(*) FROM {G}.fact_contact WHERE contact_id = 'CT000044' AND handle_time_s IS NULL AND is_inbound") == 1)

# COMMAND ----------

# 4. UK local time around the clock change (BST ends 01:00 UTC on 25 Oct 2026)
cases = spark.sql("""
  SELECT CAST(from_utc_timestamp(TIMESTAMP'2026-10-24 23:30:00', 'Europe/London') AS STRING) AS bst_late_evening,
         CAST(from_utc_timestamp(TIMESTAMP'2026-10-25 23:30:00', 'Europe/London') AS STRING) AS gmt_late_evening,
         CAST(from_utc_timestamp(TIMESTAMP'2026-10-14 19:30:00', 'Europe/London') AS STRING) AS bst_session,
         CAST(from_utc_timestamp(TIMESTAMP'2026-11-10 19:30:00', 'Europe/London') AS STRING) AS gmt_session""").first()
check("23:30 UTC in BST -> next UK day 00:30", cases.bst_late_evening.startswith("2026-10-25 00:30"), cases.bst_late_evening)
check("23:30 UTC in GMT -> same day 23:30", cases.gmt_late_evening.startswith("2026-10-25 23:30"), cases.gmt_late_evening)
check("session in BST shifts +1h", cases.bst_session.startswith("2026-10-14 20:30"), cases.bst_session)
check("session in GMT unchanged", cases.gmt_session.startswith("2026-11-10 19:30"), cases.gmt_session)
check("fact uses UK time (S00072 19:30 UTC -> 20:30 UK)",
      str(one(f"SELECT scheduled_start_uk FROM {G}.fact_session WHERE session_id = 'S00072'")).startswith("2026-10-14 20:30"))

# COMMAND ----------

# 5. No PII in Gold
pii = {"first_name", "last_name", "date_of_birth", "postcode", "guardian_phone", "phone_number", "learner_ref"}
leaked = {t: pii & {c.lower() for c in spark.table(f"{G}.{t}").columns}
          for t in ["dim_learner", "fact_session", "fact_contact", "daily_programme_metrics", "daily_queue_metrics"]}
check("no PII columns in Gold", not any(leaked.values()), str(leaked))

# COMMAND ----------

# 6. Idempotency
fp = lambda: (one(f"SELECT sum(hash(*)) FROM {G}.daily_programme_metrics"), one(f"SELECT sum(hash(*)) FROM {G}.daily_queue_metrics"),
              one(f"SELECT sum(hash(session_id, learner_sk, session_date_key)) FROM {G}.fact_session"))
before = fp()
dbutils.notebook.run("../src/gold/06_gold", 600, {"catalog": CATALOG})
check("re-run produces identical Gold", fp() == before)

# COMMAND ----------

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
assert not failed, f"Failed: {failed}"
