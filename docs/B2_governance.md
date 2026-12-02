# Exercise B2 – Governance

Implementation: `src/governance/07_governance.sql`

## Principles
1. **Minimise first, then mask.** Gold was designed without `guardian_phone`, `phone_number` or full `postcode`.
   It exposes only `postcode_district` and the HMAC `learner_ref_token`. A column that isn't in Gold can't leak from
   Gold, whatever a grant or mask gets wrong. Masking is the second line of defence, applied wherever these columns
   do exist (Silver, Bronze) and to any future Gold table that needs them.
2. **One policy, many columns.** Each rule is a SQL function in `kl_dev.governance`, attached with
   `ALTER TABLE … ALTER COLUMN … SET MASK`. Who may see PII in clear is decided in exactly one place,
   `can_see_pii()`, so a change of policy is a one-line change.
3. **Membership unmasks, not grants.** A grant decides *whether* you can query a table. Group membership decides
   *what you see* in a masked column. Analysts and PII readers query the same tables; only the output differs.

## Masks
| Column(s) | Default view | `pii-readers` / pipelines |
|---|---|---|
| `guardian_phone`, `phone_number` | `+44*******178` (country code and last 3 digits: enough to confirm a caller, not to dial) | full number |
| `postcode` | `SW15 ***` (outward code; the same granularity Gold already exposes) | full postcode |
| Bronze `_raw`, `learner_ref` | `[REDACTED]` | full value |

Bronze `_raw` holds the entire source record. Masking `phone_number` while leaving `_raw` readable would leak the
same number, so `_raw` is redacted too.

**Pipelines must be exempt.** A mask applies to every reader, including the job that builds Silver from Bronze.
If the job identity weren't exempt, Silver would be rebuilt from masked values: tokens computed from `[REDACTED]`
and phone matching broken. So `can_see_pii()` returns true for `pii-readers` and for `kl-pipelines` (the
service principals). I treat this as the most likely way to break production with a governance change.

## Grants
```sql
GRANT USE CATALOG ON CATALOG kl_dev            TO `data-analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA kl_dev.gold TO `data-analysts`;   -- schema level: covers future Gold tables
-- pii-readers: the same, plus SELECT on silver.learners and silver.contacts
```
No human group is granted `landing` or `bronze`, and no human group has `MODIFY` anywhere. In `kl_prod`, the catalog
and schemas are **owned by the deployment service principal**, the only identity that writes. Humans change prod only
through CI/CD, which meets the "humans have no write access to prod" rule.

## Controls around it
- **Account-level groups** (`is_account_group_member`), managed by SCIM from Entra ID, so membership is governed by
  the joiners/movers/leavers process. `pii-readers` membership needs an approval and a periodic review.
- **Audit:** queries against masked tables are visible in `system.access.audit`. Review who in `pii-readers` actually
  reads PII; members who never do should be removed (least privilege over time).
- **At scale:** tag PII columns (e.g. `pii = phone`) and use attribute-based policies, so new columns are masked by
  their tag automatically rather than by a per-column `ALTER`.
- **Next step:** a row filter for learners with special educational needs, if SEN status is ever added, since that
  is special-category data.

## Verification
Run section 4 of the notebook as a member of `data-analysts` and again as a member of `pii-readers`, and screenshot
both. `SHOW GRANTS ON SCHEMA kl_dev.gold` and `DESCRIBE TABLE EXTENDED` show the grants and the attached masks.
