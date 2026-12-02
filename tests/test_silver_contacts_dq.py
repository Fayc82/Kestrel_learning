# Databricks notebook source
# MAGIC %md
# MAGIC # Silver contacts and data quality – tests
# MAGIC Run after `src/silver/04_silver_contacts` and `src/silver/05_data_quality`.

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")
dbutils.widgets.text("catalog", "kl_dev")
CATALOG = dbutils.widgets.get("catalog")
S = f"{CATALOG}.silver"
T = f"{S}.contacts"

results = []
def check(name, condition, detail=""):
    results.append((name, bool(condition)))
    print(f"{'PASS' if condition else 'FAIL'}  {name}  {detail}")

def one(sql):
    return spark.sql(sql).first()[0]

def fingerprint():
    return one(f"""SELECT concat(count(*), ':', sum(hash(contact_id, started_at, wait_time_s, answered, abandoned,
                   talk_time_s, hold_time_s, acw_time_s, disposition_code, _api_page))) FROM {T}""")

# COMMAND ----------

# Contacts: counts derived independently from the 4 API pages (115 records, 3 repeated -> 112)
check("contacts = 112", one(f"SELECT count(*) FROM {T}") == 112)
check("contact_id unique", one(f"SELECT count(*) - count(DISTINCT contact_id) FROM {T}") == 0)
check("inbound = 92, outbound = 20",
      (one(f"SELECT count_if(contact_type='inbound') FROM {T}"), one(f"SELECT count_if(contact_type='outbound') FROM {T}")) == (92, 20))
check("nothing quarantined", one(f"SELECT count(*) FROM {S}.contacts_quarantine") == 0)

check("page overlap resolved to the later, more complete copy",
      one(f"""SELECT count_if(disposition_code IS NOT NULL AND _api_page = 3) FROM {T}
              WHERE contact_id IN ('CT000085','CT000086','CT000025')""") == 3)
check("wait_time_s sent as a string is cast (CT000051 = 11)",
      one(f"SELECT wait_time_s FROM {T} WHERE contact_id = 'CT000051'") == 11)
check("page-4 '+00:00' timestamps parsed",
      one(f"SELECT count_if(started_at IS NULL) FROM {T} WHERE _api_page = 4") == 0
      and str(one(f"SELECT started_at FROM {T} WHERE contact_id = 'CT000078'")) == "2026-11-05 12:20:18")
r = spark.sql(f"SELECT hold_time_s, talk_time_s, dq_warnings FROM {T} WHERE contact_id = 'CT000044'").first()
check("negative hold nulled and flagged, other fields kept (CT000044)",
      r.hold_time_s is None and r.talk_time_s == 703 and "negative_hold_time_s" in r.dq_warnings, str(r))
check("no negative durations remain",
      one(f"SELECT count_if(least(wait_time_s, talk_time_s, hold_time_s, acw_time_s) < 0) FROM {T}") == 0)
check("phones are E.164", one(f"SELECT count_if(phone_number NOT RLIKE '^\\\\+44[0-9]{{10}}$') FROM {T}") == 0)

# COMMAND ----------

# Idempotency
before = fingerprint()
dbutils.notebook.run("../src/silver/04_silver_contacts", 600, {"catalog": CATALOG})
dbutils.notebook.run("../src/silver/04_silver_contacts", 600, {"catalog": CATALOG, "full_refresh": "true"})
check("contacts re-run and full refresh unchanged", fingerprint() == before)

# COMMAND ----------

# Data quality register: latest run
dq = {r.check_name: r for r in spark.sql(f"""
        SELECT * FROM {S}.dq_results WHERE run_ts = (SELECT max(run_ts) FROM {S}.dq_results)""").collect()}
check("at least 4 checks recorded", len(dq) >= 4, str(len(dq)))
check("every action is drop / quarantine / warn", all(r.action in ("drop", "quarantine", "warn") for r in dq.values()))
check("no check blocked the run", all(r.status != "BLOCK" for r in dq.values()),
      str([n for n, r in dq.items() if r.status == "BLOCK"]))
expected_failures = {
    "session_id not null": 1, "scheduled_start not > 365 days after event": 1, "CDC event not duplicated": 5,
    "session learner exists in learners": 1, "learner_ref passes Mod-11": 2, "learner row not duplicated": 3,
    "contact durations >= 0": 1, "contact not duplicated across pages": 3,
    "source SL flag agrees with wait_time_s <= 30": 0, "status in valid set (after normalising)": 0,
    "contact_id and contact_type valid": 0,
}
for name, n in expected_failures.items():
    got = dq[name].failed_rows if name in dq else None
    check(f"DQ '{name}' = {n}", got == n, f"got {got}")

# COMMAND ----------

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
assert not failed, f"Failed: {failed}"
