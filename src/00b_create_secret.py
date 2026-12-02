# Databricks notebook source
# MAGIC %md
# MAGIC # One-off: create the pseudonymisation key
# MAGIC Generates a random 256-bit key and stores it in a Databricks secret scope. It is **never printed**.
# MAGIC Run once per environment. In production the key lives in Azure Key Vault (a Key Vault-backed scope),
# MAGIC prod and dev use different keys, and only the pipeline's service principal can read it.
# MAGIC
# MAGIC **Do not re-run once Silver is built.** A new key changes every token, which breaks joins to anything
# MAGIC already tokenised. Key rotation is a planned re-tokenisation, not a casual re-run.

# COMMAND ----------

import secrets
from databricks.sdk import WorkspaceClient

SCOPE, KEY = "kestrel", "learner_ref_hmac_key"
w = WorkspaceClient()

if SCOPE not in [s.name for s in w.secrets.list_scopes()]:
    w.secrets.create_scope(scope=SCOPE)

if KEY in [k.key for k in w.secrets.list_secrets(scope=SCOPE)]:
    print(f"Secret {SCOPE}/{KEY} already exists. Left unchanged.")
else:
    w.secrets.put_secret(scope=SCOPE, key=KEY, string_value=secrets.token_hex(32))
    print(f"Created secret {SCOPE}/{KEY}")
