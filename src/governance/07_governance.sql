-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Exercise B2 – Unity Catalog grants and column masks
-- MAGIC
-- MAGIC **Requirement:** `data-analysts` can SELECT the Gold tables; `guardian_phone`, `phone_number` and `postcode`
-- MAGIC are masked; only members of `pii-readers` see the unmasked values.
-- MAGIC
-- MAGIC **Layered approach**
-- MAGIC 1. **Minimise.** Gold doesn't contain phone numbers or full postcodes at all, only `postcode_district` and the
-- MAGIC    pseudonymised `learner_ref_token`. A column that isn't there can't leak.
-- MAGIC 2. **Mask wherever the columns do exist** (Silver and Bronze). Each mask policy is defined **once** as a function
-- MAGIC    and attached to every column that holds that data. Any future Gold table that needs one of these columns
-- MAGIC    (for example an Ops callback list) gets the same policy with a single `ALTER … SET MASK`.
-- MAGIC 3. **Least-privilege grants.** Analysts get Gold only, read-only. Bronze is not granted to any human group.
-- MAGIC
-- MAGIC The groups must already exist at **account** level. `is_account_group_member()` checks account groups,
-- MAGIC which stay consistent across workspaces; the older `is_member()` only sees workspace-local groups.
-- MAGIC
-- MAGIC **Important: the pipelines must see unmasked data.** A mask applies to every reader, including the job
-- MAGIC that builds Silver from Bronze. If the job identity isn't exempt, Silver gets rebuilt from masked values:
-- MAGIC tokens computed from `[REDACTED]`, phone matching broken. So the exemption covers the pipeline service
-- MAGIC principals' group (`kl-pipelines`) as well as `pii-readers`. It is defined in one function, `can_see_pii()`.
-- MAGIC
-- MAGIC **Run this last, in dev.** After it has run, re-run the pipeline notebooks only as a member of `pii-readers`
-- MAGIC or `kl-pipelines`, or Silver and Gold will be rebuilt from masked values.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS kl_dev.governance COMMENT 'Shared access policies (masks, row filters)';

-- COMMAND ----------

-- MAGIC %md ### 1. Mask policies (defined once, reused everywhere)

-- COMMAND ----------

-- The single place that decides who may see personal data in clear
CREATE OR REPLACE FUNCTION kl_dev.governance.can_see_pii()
RETURNS BOOLEAN
COMMENT 'True for approved humans (pii-readers) and the pipeline service principals (kl-pipelines)'
RETURN is_account_group_member('pii-readers') OR is_account_group_member('kl-pipelines');

-- Phone: pii-readers see it all. Everyone else sees the country code and last 3 digits only
-- (enough to confirm "is this the number ending 123?" on a call, not enough to dial).
CREATE OR REPLACE FUNCTION kl_dev.governance.mask_phone(phone STRING)
RETURNS STRING
COMMENT 'Column mask: full phone for pii-readers, otherwise +44*******123'
RETURN CASE
  WHEN phone IS NULL                          THEN NULL
  WHEN kl_dev.governance.can_see_pii()         THEN phone
  ELSE concat(left(phone, 3), repeat('*', greatest(length(phone) - 6, 0)), right(phone, 3))
END;

-- Postcode: everyone else sees the outward code only (e.g. 'SW15 ***'), the same district granularity Gold exposes.
CREATE OR REPLACE FUNCTION kl_dev.governance.mask_postcode(postcode STRING)
RETURNS STRING
COMMENT 'Column mask: full postcode for pii-readers, otherwise outward code only'
RETURN CASE
  WHEN postcode IS NULL                       THEN NULL
  WHEN kl_dev.governance.can_see_pii()         THEN postcode
  ELSE concat(regexp_extract(postcode, '^(\\S+)', 1), ' ***')
END;

-- Free-text columns that may embed PII (Bronze _raw holds the whole source record, phone included):
-- fully redacted for everyone outside pii-readers.
CREATE OR REPLACE FUNCTION kl_dev.governance.mask_redact(value STRING)
RETURNS STRING
COMMENT 'Column mask: value for pii-readers, otherwise REDACTED'
RETURN CASE WHEN kl_dev.governance.can_see_pii() THEN value
            WHEN value IS NULL THEN NULL ELSE '[REDACTED]' END;

-- COMMAND ----------

-- MAGIC %md ### 2. Attach the masks to every column holding this data

-- COMMAND ----------

-- Silver (typed, standardised)
ALTER TABLE kl_dev.silver.learners ALTER COLUMN guardian_phone SET MASK kl_dev.governance.mask_phone;
ALTER TABLE kl_dev.silver.learners ALTER COLUMN postcode       SET MASK kl_dev.governance.mask_postcode;
ALTER TABLE kl_dev.silver.contacts ALTER COLUMN phone_number   SET MASK kl_dev.governance.mask_phone;

-- Bronze: defence in depth (Bronze is not granted to analysts anyway).
-- Masking only the named columns would leave the same values readable in _raw, so _raw is redacted too.
ALTER TABLE kl_dev.bronze.learners ALTER COLUMN guardian_phone SET MASK kl_dev.governance.mask_phone;
ALTER TABLE kl_dev.bronze.learners ALTER COLUMN postcode       SET MASK kl_dev.governance.mask_postcode;
ALTER TABLE kl_dev.bronze.learners ALTER COLUMN learner_ref    SET MASK kl_dev.governance.mask_redact;
ALTER TABLE kl_dev.bronze.learners ALTER COLUMN _raw           SET MASK kl_dev.governance.mask_redact;
ALTER TABLE kl_dev.bronze.contacts ALTER COLUMN phone_number   SET MASK kl_dev.governance.mask_phone;
ALTER TABLE kl_dev.bronze.contacts ALTER COLUMN _raw           SET MASK kl_dev.governance.mask_redact;

-- Any Gold table that later carries one of these columns gets the same policy, e.g.:
-- ALTER TABLE kl_dev.gold.<table> ALTER COLUMN phone_number SET MASK kl_dev.governance.mask_phone;

-- COMMAND ----------

-- MAGIC %md ### 3. Grants (least privilege, read-only for humans)

-- COMMAND ----------

-- Analysts: browse the catalog, read Gold. A schema-level SELECT also covers Gold tables created later.
GRANT USE CATALOG ON CATALOG kl_dev            TO `data-analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA kl_dev.gold TO `data-analysts`;

-- PII readers (a small, approved group): read Gold, plus the Silver tables that hold contact details.
-- Membership of this group, not the grant, is what unmasks the values.
GRANT USE CATALOG ON CATALOG kl_dev                   TO `pii-readers`;
GRANT USE SCHEMA, SELECT ON SCHEMA kl_dev.gold        TO `pii-readers`;
GRANT USE SCHEMA ON SCHEMA kl_dev.silver              TO `pii-readers`;
GRANT SELECT ON TABLE kl_dev.silver.learners          TO `pii-readers`;
GRANT SELECT ON TABLE kl_dev.silver.contacts          TO `pii-readers`;

-- No human group gets landing or bronze, and no human group gets MODIFY anywhere.
-- In kl_prod the catalog and schemas are owned by the deployment service principal, which is the only
-- identity that writes. Humans read through these grants and change things only through CI/CD.

-- COMMAND ----------

-- MAGIC %md ### 4. Verify

-- COMMAND ----------

-- What does the current user see? Run once as an analyst and once as a pii-reader for evidence.
SELECT is_account_group_member('data-analysts') AS is_analyst,
       is_account_group_member('pii-readers')   AS is_pii_reader,
       kl_dev.governance.can_see_pii()          AS sees_pii_in_clear;

SELECT learner_id, guardian_phone, postcode FROM kl_dev.silver.learners WHERE is_current LIMIT 5;
SELECT contact_id, phone_number            FROM kl_dev.silver.contacts LIMIT 5;

-- Grants in force on Gold
SHOW GRANTS ON SCHEMA kl_dev.gold;

-- The mask is listed against the column in the table details
DESCRIBE TABLE EXTENDED kl_dev.silver.contacts;
