# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Bronze tests – evidence for the README
# MAGIC Run after `src/bronze/01_bronze_ingest`. Every check prints PASS/FAIL, and the notebook
# MAGIC fails if any check fails. Screenshot the output as testing evidence.
# MAGIC
# MAGIC | # | Test | Proves |
# MAGIC |---|---|---|
# MAGIC | 1 | Row counts reconcile to the source files | Nothing lost or invented on load |
# MAGIC | 2 | Re-run the ingest → counts unchanged | Idempotent |
# MAGIC | 3 | Same file dropped again under a new name → skipped | File-level dedupe by content hash |
# MAGIC | 4 | No duplicate `_record_key`; metadata never null | Row-level idempotency key and lineage |
# MAGIC | 5 | Schema change on API page 3 captured, nothing unexpected dropped | Schema evolution |
# MAGIC | 6 | Known source data issues are still visible in Bronze | Bronze is faithful; cleaning is Silver's job |

# COMMAND ----------

dbutils.widgets.text("catalog", "kl_dev")
CATALOG = dbutils.widgets.get("catalog")
BRONZE = f"{CATALOG}.bronze"
LANDING = f"/Volumes/{CATALOG}/landing/raw"
INGEST_NOTEBOOK = "../src/bronze/01_bronze_ingest"

# Counted independently from the raw files (see README, "Testing")
EXPECTED = {"learners": 69,        # 70 lines minus header
            "sessions_cdc": 256,   # 257 lines minus 1 blank trailing line
            "contacts": 115}       # 28 + 28 + 31 + 28 records across 4 pages

results = []
def check(name, condition, detail=""):
    results.append((name, bool(condition)))
    print(f"{'PASS' if condition else 'FAIL'}  {name}  {detail}")

def counts():
    return {t: spark.table(f"{BRONZE}.{t}").count() for t in EXPECTED}

# COMMAND ----------

# 1. Reconciliation to source
c1 = counts()
for t, n in EXPECTED.items():
    check(f"row count {t}", c1[t] == n, f"bronze={c1[t]} expected={n}")

display(spark.sql(f"""
  SELECT m.source, m.file_path, m.rows_loaded, b.n AS rows_in_bronze
  FROM {BRONZE}._ingestion_manifest m
  JOIN (SELECT _source_file_hash, count(*) n FROM {BRONZE}.learners GROUP BY 1
        UNION ALL SELECT _source_file_hash, count(*) FROM {BRONZE}.sessions_cdc GROUP BY 1
        UNION ALL SELECT _source_file_hash, count(*) FROM {BRONZE}.contacts GROUP BY 1) b
    ON b._source_file_hash = m.file_hash
  ORDER BY m.source, m.file_path"""))

# COMMAND ----------

# 2. Idempotency: run the whole ingest again
dbutils.notebook.run(INGEST_NOTEBOOK, 600, {"catalog": CATALOG})
c2 = counts()
check("re-run adds no rows", c2 == c1, f"before={c1} after={c2}")

# COMMAND ----------

# 3. Same content, new file name (e.g. an upstream re-send)
dup_path = f"{LANDING}/learners/learners_resend_copy.csv"
dbutils.fs.cp(f"{LANDING}/learners/learners.csv", dup_path)
try:
    dbutils.notebook.run(INGEST_NOTEBOOK, 600, {"catalog": CATALOG})
    c3 = counts()
    check("re-sent file with new name is skipped", c3 == c1, f"after={c3}")
finally:
    dbutils.fs.rm(dup_path)

# COMMAND ----------

# 4. Keys and lineage metadata
for t in EXPECTED:
    dups = spark.sql(f"SELECT count(*) - count(DISTINCT _record_key) AS d FROM {BRONZE}.{t}").first().d
    check(f"{t}: _record_key unique", dups == 0, f"duplicates={dups}")
    nulls = spark.sql(f"""SELECT count(*) AS n FROM {BRONZE}.{t}
                          WHERE _source_file IS NULL OR _ingested_at IS NULL OR _batch_id IS NULL
                             OR _source_file_hash IS NULL OR _source_row_number IS NULL""").first().n
    check(f"{t}: metadata populated", nulls == 0, f"rows with null metadata={nulls}")

# COMMAND ----------

# 5. Schema change between API pages: disposition_code appears from page 3
by_page = {r._api_page: r.n for r in spark.sql(f"""
    SELECT _api_page, count(disposition_code) AS n FROM {BRONZE}.contacts GROUP BY 1""").collect()}
check("disposition_code absent on pages 1-2", by_page.get("1") == 0 and by_page.get("2") == 0, str(by_page))
check("disposition_code captured on pages 3-4", by_page.get("3", 0) > 0 and by_page.get("4", 0) > 0, str(by_page))
unexpected = spark.sql(f"""SELECT count(*) n FROM {BRONZE}.contacts WHERE size(_unexpected_fields) > 0""").first().n
check("no unmapped contact fields", unexpected == 0, f"rows={unexpected}")

# COMMAND ----------

# 6. Bronze stays faithful: known data issues must still be visible here
issues = {
  "learners: exact duplicate rows (L0036, L0037)":
     f"SELECT count(*) - count(DISTINCT _raw) FROM {BRONZE}.learners",
  "learners: multiple versions per learner_id":
     f"SELECT count(*) - count(DISTINCT learner_id) FROM {BRONZE}.learners",
  "cdc: exact duplicate events":
     f"SELECT count(*) - count(DISTINCT _raw) FROM {BRONZE}.sessions_cdc",
  "cdc: delete events":
     f"SELECT count(*) FROM {BRONZE}.sessions_cdc WHERE op = 'd'",
  "cdc: event with null session_id":
     f"SELECT count(*) FROM {BRONZE}.sessions_cdc WHERE session_id IS NULL AND op <> 'd'",
  "contacts: contact_id on more than one page":
     f"SELECT count(*) - count(DISTINCT contact_id) FROM {BRONZE}.contacts",
  "contacts: wait_time_s sent as a JSON string":
     f"""SELECT count(*) FROM {BRONZE}.contacts WHERE _raw RLIKE '"wait_time_s":\\\\s*"'""",
}
expected_issue_counts = {
  "learners: exact duplicate rows (L0036, L0037)": 2,
  "learners: multiple versions per learner_id": 17,
  "cdc: exact duplicate events": 5,
  "cdc: delete events": 3,
  "cdc: event with null session_id": 1,
  "contacts: contact_id on more than one page": 3,
  "contacts: wait_time_s sent as a JSON string": 2,
}
for name, sql in issues.items():
    n = spark.sql(sql).first()[0]
    check(name, n == expected_issue_counts[name], f"found={n}")

# COMMAND ----------

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
assert not failed, f"Failed: {failed}"