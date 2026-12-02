# Databricks notebook source
# MAGIC %md
# MAGIC # Silver learners – tests
# MAGIC Run after `src/silver/03_silver_learners`. Prints PASS/FAIL for each check and fails if any check fails.
# MAGIC
# MAGIC | # | Test | Proves |
# MAGIC |---|---|---|
# MAGIC | 1 | Version and learner counts match an independent count from the raw file | Deduplication and change detection |
# MAGIC | 2 | SCD2 integrity: one current row each, no gaps or overlaps | Valid history |
# MAGIC | 3 | Named edge cases (L0001, L0022, L0046, L0051, L0052) | Each data issue is handled as designed |
# MAGIC | 4 | Pseudonymisation: no raw reference, stable keyed tokens, not a plain hash | Method is sound |
# MAGIC | 5 | Re-run and full refresh → identical | Idempotent |
# MAGIC | 6 | An older version arriving late is inserted into the middle of the history | Out-of-order safe |

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "kl_dev")
CATALOG = dbutils.widgets.get("catalog")
SILVER = f"{CATALOG}.silver"
T = f"{SILVER}.learners"
BRONZE_TABLE = f"{CATALOG}.bronze.learners"
NOTEBOOK = "../src/silver/03_silver_learners"
SCRATCH = "test_scratch"

results = []
def check(name, condition, detail=""):
    results.append((name, bool(condition)))
    print(f"{'PASS' if condition else 'FAIL'}  {name}  {detail}")

def one(sql):
    return spark.sql(sql).first()[0]

def fingerprint(table):
    return one(f"""SELECT concat(count(*), ':', sum(hash(learner_id, learner_ref_token, postcode, school_code,
                   guardian_phone, valid_from, valid_to, is_current))) FROM {table}""")

def history(sid, table=T):
    return [(str(r.valid_from)[:16], str(r.valid_to)[:10], r.is_current, r.postcode, r.school_code)
            for r in spark.sql(f"SELECT * FROM {table} WHERE learner_id = '{sid}' ORDER BY valid_from").collect()]

# COMMAND ----------

# 1. Counts (derived independently from learners.csv: 69 rows -> 3 duplicates removed -> 66 versions of 52 learners)
check("versions = 66", one(f"SELECT count(*) FROM {T}") == 66)
check("learners = 52", one(f"SELECT count(DISTINCT learner_id) FROM {T}") == 52)
check("nothing quarantined", one(f"SELECT count(*) FROM {SILVER}.learners_quarantine") == 0)

# COMMAND ----------

# 2. SCD2 integrity
check("exactly one current row per learner",
      one(f"SELECT count(*) FROM (SELECT learner_id FROM {T} GROUP BY 1 HAVING count_if(is_current) <> 1)") == 0)
check("valid_from < valid_to", one(f"SELECT count_if(valid_from >= valid_to) FROM {T}") == 0)
check("current rows are open-ended",
      one(f"SELECT count_if(is_current AND valid_to <> TIMESTAMP'9999-12-31') FROM {T}") == 0)
gaps = one(f"""SELECT count(*) FROM (
    SELECT valid_to, lead(valid_from) OVER (PARTITION BY learner_id ORDER BY valid_from) AS next_from FROM {T})
  WHERE next_from IS NOT NULL AND next_from <> valid_to""")
check("no gaps or overlaps between versions", gaps == 0, f"bad boundaries={gaps}")
check("no consecutive versions identical", one(f"""SELECT count(*) FROM (
    SELECT _attr_hash, lag(_attr_hash) OVER (PARTITION BY learner_id ORDER BY valid_from) AS prev FROM {T})
  WHERE _attr_hash = prev""") == 0)

# COMMAND ----------

# 3. Edge cases
h = history("L0001")
check("L0001: 3 versions, current school 133494", len(h) == 3 and h[-1][4] == "133494" and h[-1][2], str(h))
check("L0022: same row in two timestamp formats -> 1 version", len(history("L0022")) == 1, str(history("L0022")))
h = history("L0046")
check("L0046: postcode ZE1 5DE -> CR6 4HK", [x[3] for x in h] == ["ZE1 5DE", "CR6 4HK"], str(h))
status = {r.learner_id: r.learner_ref_status for r in spark.sql(
    f"SELECT learner_id, learner_ref_status FROM {T} WHERE is_current").collect()}
check("L0051 missing ref -> status missing, no token", status.get("L0051") == "missing"
      and one(f"SELECT learner_ref_token FROM {T} WHERE learner_id='L0051' AND is_current") is None)
check("L0052 bad check digit flagged", status.get("L0052") == "invalid_check_digit")
check("50 learners have a valid ref", sum(v == "valid" for v in status.values()) == 50)
check("phones are E.164", one(f"SELECT count_if(guardian_phone NOT RLIKE '^\\\\+44[0-9]{{10}}$') FROM {T}") == 0)

# COMMAND ----------

# 4. Pseudonymisation
cols = [c.lower() for c in spark.table(T).columns]
check("raw learner_ref not in Silver", "learner_ref" not in cols, str(cols))
check("tokens are 64-hex", one(f"SELECT count_if(learner_ref_token NOT RLIKE '^[0-9a-f]{{64}}$') FROM {T}") == 0)
check("same learner -> same token in every version",
      one(f"SELECT count(*) FROM (SELECT learner_id FROM {T} GROUP BY 1 HAVING count(DISTINCT learner_ref_token) > 1)") == 0)
check("distinct refs -> distinct tokens",
      one(f"SELECT count(DISTINCT learner_ref_token) FROM {T}") ==
      one(f"""SELECT count(DISTINCT regexp_replace(b.learner_ref, '[^0-9]', '')) FROM {BRONZE_TABLE} b
              JOIN {T} s ON s.learner_id = trim(b.learner_id) AND s.learner_ref_status = 'valid'"""))
plain_hash_matches = one(f"""
  SELECT count(*) FROM {BRONZE_TABLE} b JOIN {T} s ON s.learner_id = trim(b.learner_id)
  WHERE s.learner_ref_token = sha2(regexp_replace(b.learner_ref, '[^0-9]', ''), 256)""")
check("token is keyed (not equal to a plain SHA-256 of the ref)", plain_hash_matches == 0)

# COMMAND ----------

# 5. Idempotency
before = fingerprint(T)
dbutils.notebook.run(NOTEBOOK, 600, {"catalog": CATALOG})
dbutils.notebook.run(NOTEBOOK, 600, {"catalog": CATALOG, "full_refresh": "true"})
check("re-run and full refresh unchanged", fingerprint(T) == before)

# COMMAND ----------

# 6. Late-arriving OLDER version for L0046 (between its two existing versions), in a scratch schema
spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCRATCH} CASCADE")
spark.sql(f"CREATE SCHEMA {CATALOG}.{SCRATCH}")
scratch_bronze = f"{CATALOG}.{SCRATCH}.bronze_learners"
try:
    spark.table(BRONZE_TABLE).write.saveAsTable(scratch_bronze)
    args = {"catalog": CATALOG, "bronze_table": scratch_bronze, "silver_schema": SCRATCH}
    dbutils.notebook.run(NOTEBOOK, 600, args)

    (spark.table(BRONZE_TABLE).where("learner_id = 'L0046'").limit(1)
     .withColumn("postcode", F.lit("MID 1AA"))
     .withColumn("updated_at", F.lit("2026-03-01 12:00:00"))
     .withColumn("_record_key", F.lit("test-late-version"))
     .withColumn("_ingested_at", F.current_timestamp())
     .write.mode("append").saveAsTable(scratch_bronze))
    dbutils.notebook.run(NOTEBOOK, 600, args)

    h = history("L0046", f"{CATALOG}.{SCRATCH}.learners")
    check("late version inserted in the middle",
          [x[3] for x in h] == ["ZE1 5DE", "MID 1AA", "CR6 4HK"]
          and h[0][1] == "2026-03-01" and h[1][1] == "2026-11-10" and h[2][2], str(h))
finally:
    spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCRATCH} CASCADE")

# COMMAND ----------

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
assert not failed, f"Failed: {failed}"
