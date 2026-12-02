# Kestrel Learning – Operations lakehouse (Data Engineer assessment)

Databricks (Free Edition, serverless) · PySpark + SQL · Unity Catalog `kl_dev` · Delta · Bronze → Silver → Gold

## How to run
1. Run `src/00_setup.sql`. It creates the `kl_dev` catalog, the schemas and the `landing.raw` volume.
2. Upload `data/learners/*`, `data/sessions_cdc/*` and `data/contacts/*` into the matching folders under `/Volumes/kl_dev/landing/raw/`.
3. Run `src/bronze/01_bronze_ingest`, then `tests/test_bronze`.
4. Run `src/silver/02_silver_sessions`, then `tests/test_silver_sessions`.
5. Run `src/00b_create_secret` once (it creates the pseudonymisation key), then `src/silver/03_silver_learners` and `tests/test_silver_learners`.
6. Run `src/silver/04_silver_contacts`, then `src/silver/05_data_quality`, then `tests/test_silver_contacts_dq`.
7. Run `src/gold/06_gold`, then `tests/test_gold`.
8. Exercise B2: create the account groups `data-analysts`, `pii-readers` and `kl-pipelines`, then run `src/governance/07_governance.sql` **last**. After that, re-run pipelines only as a member of `pii-readers` or `kl-pipelines`.

## Bronze design (Exercise A1)
- **Faithful and replayable.** Every business field lands as `STRING`, plus `_raw` (the original line or record). Nothing is cleaned or deduplicated, so type drift can't break the load and Silver can always be rebuilt from Bronze.
- **Lineage metadata on every row:** `_source_system`, `_source_file`, `_source_file_hash`, `_source_file_modified_at`, `_source_row_number`, `_ingested_at`, `_batch_id`. API rows also carry `_api_page`, `_api_page_size` and `_api_next_page_token`.
- **Incremental:** only files whose SHA-256 content hash is not already in `bronze._ingestion_manifest` are read.
- **Idempotent, at two levels.** (1) The file-hash manifest means a re-run, or the same file re-sent under a new name, loads nothing. (2) Each row has a deterministic `_record_key = sha2(source|file_hash|row_number)`, inserted via `MERGE … WHEN NOT MATCHED`. A run that dies between writing data and updating the manifest can therefore be retried safely. The manifest is written last, and only after a per-file row-count reconciliation passes.
- **Schema drift:** `MERGE WITH SCHEMA EVOLUTION` adds new columns. Fields outside the contract are listed in `_unexpected_fields` and reported, never dropped. A changed CSV header fails the run, rather than risking mis-mapped columns.
- **Production API ingestion:** see `docs/api_ingestion_production.md` (OAuth2 service principal, token-based pagination with checkpointing, 429/`Retry-After`, exponential backoff with jitter).
- **Trade-off:** on a production lakehouse I would use Auto Loader (`cloudFiles`) inside a declarative pipeline, because its checkpoint gives exactly-once file tracking natively. Here I implemented the manifest explicitly, so the idempotency mechanism is visible and testable. Reading whole files (`binaryFile`) is fine at this scale; Auto Loader is what makes it scale.

## Silver sessions from CDC (Exercise A2)
- **`lsn` decides, not arrival order.** Per session, the highest `lsn` wins (`lsn` is the source's commit order). Exact duplicates collapse on `(session_id, lsn)`.
- **MERGE only applies newer events** (`incoming.lsn > target._lsn`), so late, older events can't overwrite newer state, and re-runs are no-ops.
- **Deletes are tombstones** (`is_deleted = true`). If the row were physically deleted, a late older update would re-insert it. `silver.sessions_current` exposes live rows to Gold.
- **Incremental** via a Bronze `_ingested_at` watermark. Because the merge is idempotent, the watermark only saves work; correctness doesn't depend on it.
- **Quarantine** (`silver.sessions_quarantine`, with a `dq_reason`): null `session_id`, invalid op/lsn/status/programme, unparseable or far-future `scheduled_start` (more than 365 days after the event).
- In production this would be `AUTO CDC … SEQUENCE BY lsn APPLY AS DELETE WHEN op = 'd'` in a declarative pipeline, which has the same semantics. It's written out here so the logic is visible and testable.
- **Result:** 256 events → 2 quarantined, 5 duplicates → 123 sessions (3 tombstones) → **120 current** (Attended 76, No-show 18, Booked 15, Cancelled 11).

## Silver learners, SCD Type 2 (Exercise A3)
- **History:** one row per real change, with `valid_from`, `valid_to` (exclusive; `9999-12-31` for the current version) and `is_current`. Exact duplicates are removed, including the same row written in two timestamp formats (L0022). Rows that change nothing are not new versions. **69 rows → 66 versions of 52 learners.**
- **Out-of-order safe:** for each learner with new Bronze data, the whole history is rebuilt from Bronze and swapped in with one atomic MERGE. A late, older version therefore lands in the middle and the neighbouring `valid_to` dates are corrected. An append-only "close current, open new" approach can't do that.
- **Pseudonymisation:** `learner_ref_token = HMAC-SHA256(key, digits-only learner_ref)`. The key is held in a secret scope and is never in code or data. It's deterministic, so Gold can join and count on the token, and the raw reference never leaves Bronze. It's keyed because a plain SHA-256 of a 10-digit reference can be reversed by brute force. It's still personal data under UK GDPR (pseudonymised, not anonymised). Only Mod-11-valid references are tokenised.
- **Standardised:** phone → E.164, postcode → upper case with a single space, names → title case, both timestamp formats → UTC.

## Gold (Exercise A5)
`fact_session` (one row per live session) and `fact_contact` (one row per contact leg) share `dim_date` and `dim_learner`. `dim_learner` is SCD2 and joined **as at** the event time. It's pseudonymised: the token, postcode district and school only, with no names, DOB, full postcode or phone. Special members are `-1` Unknown and `-2` Multiple. Calls are linked to learners by guardian phone: 73 contacts to exactly one learner, 5 to a phone shared by siblings (`-2`), 34 to no learner (`-1`). Days are **UK local** (`from_utc_timestamp(…, 'Europe/London')`, BST/GMT-aware). Each table is rebuilt atomically with `CREATE OR REPLACE`, using deterministic surrogate keys.
- **Booked** = scheduled that day and not cancelled. **No-show rate** = no-show / (attended + no-show); sessions still `Booked` are excluded because their outcome isn't known yet.
- **Service Level** = (answered ≤ 30 s + abandoned < 10 s) / (inbound − abandoned < 10 s), recomputed from `wait_time_s`. **AHT** = mean(talk + hold + ACW) over answered inbound contacts whose three parts are all valid.
- Each transfer to Escalations is its own inbound contact in that queue, so per-queue figures are right; a total across queues counts legs, not calls (use `interaction_id` for calls).

| Programme (all days) | Booked | Attended | No-show | No-show rate |
|---|---|---|---|---|
| Maths | 57 | 40 | 9 | 18.4% |
| English | 23 | 16 | 2 | 11.1% |
| Exam Prep | 29 | 20 | 7 | 25.9% |

| Queue (all days) | Inbound | SL | AHT (s) |
|---|---|---|---|
| Bookings | 28 | 73.1% | 532.7 |
| Parent Support | 30 | 72.0% | 513.5 |
| Tutor Support | 21 | 82.4% | 594.1 |
| Escalations | 13 | 75.0% | 582.5 |

## Exercise B2: Governance
See `docs/B2_governance.md`. In short: Gold already holds no phone numbers or full postcodes (minimisation first). Column masks are defined once as functions and attached wherever those columns exist, with one function (`can_see_pii()`) deciding who sees values in clear: `pii-readers` and the pipeline service principals, because a pipeline reading masked values would corrupt Silver. `data-analysts` get read-only access to Gold at schema level. No human group has access to Bronze or write access to prod.

## Data quality (Exercise A4)
Checks are enforced in each Silver notebook. `05_data_quality` measures all 11 of them per run into `silver.dq_results`, and **blocks Gold** if a quarantine or warning rate exceeds its threshold (circuit breaker: stale but correct beats fresh but wrong).

| Check | Action | Why | Found |
|---|---|---|---|
| CDC `session_id` not null | Quarantine | Can't be applied to any session | 1 |
| Status valid after normalising (`no show` → `No-show`) | Quarantine | An unknown status can't be counted | 0 |
| `scheduled_start` ≤ event + 365 days | Quarantine | 2062 is a typo; it would invent a future booking | 1 |
| Duplicate CDC event / learner row / contact across pages | Drop | Adds no information (for contacts, the later copy is kept because it has `disposition_code`) | 5 / 3 / 3 |
| Session's learner exists | Warn | May arrive late; Gold maps it to an "Unknown learner" so the session still counts | 1 (L0999) |
| `learner_ref` passes Mod-11 | Warn | Dropping the learner would orphan their sessions; the token is null instead | 2 |
| Contact durations ≥ 0 | Warn, null the field | Still counts for volume and SL; only excluded from AHT | 1 (CT000044) |
| Contact id/type valid | Quarantine | Can't deduplicate or classify as inbound | 0 |
| Source SL flag agrees with wait ≤ 30 s | Warn | Gold recomputes SL from `wait_time_s` rather than trusting the flag | 0 |

## Data issues found (all preserved in Bronze, handled in Silver)
| Source | Issue | Handling (Silver) |
|---|---|---|
| learners | 69 rows for 52 learners: several versions each, and 2 exact duplicate rows (L0036, L0037) | Dedupe exact rows; SCD2 on `updated_at` |
| learners | `updated_at` in two formats (`…T…Z` and `yyyy-MM-dd HH:mm:ss`) | Parse both to UTC |
| learners | `learner_ref` missing (L0051), fails Mod-11 (L0052) or contains spaces (L0029, L0031) | Strip non-digits. Invalid or missing → kept with `learner_ref_status` and a null token (allowed with a warning: dropping the learner would orphan their sessions) |
| learners | L0052/L0007 and L0051/L0006 share DOB, postcode and phone | Likely twin siblings; not merged. Flagged for the source team |
| learners | Phone numbers in mixed formats (`07…`, `+44…`, with spaces) | Normalise to E.164 |
| sessions CDC | Events out of order (`lsn` goes backwards 9 times in file order); 5 exact duplicate events | Order by `lsn`, latest wins; dedupe |
| sessions CDC | 3 deletes with null payload; 1 event with null `session_id` | Apply deletes; quarantine the null key |
| sessions CDC | Status `no show` vs `No-show`; `scheduled_start` in 2062 (S00124); learner `L0999` not in learners | Map to canonical status; quarantine the far-future date; flag the orphan learner |
| contacts | CT000085/086/025 appear on both page 2 and page 3; page 3 says `page_size` 31 | Dedupe on `contact_id` |
| contacts | Schema change: `disposition_code` from page 3; page 4 timestamps use `+00:00` instead of `Z` | Captured by schema evolution; parse both formats |
| contacts | `wait_time_s` sent as a string (`"11"`, `"41"`); `hold_time_s = -45` (CT000044) | Cast; quarantine negative durations |

## Testing
`tests/test_gold` covers: reconciliation from Silver to Gold to the metrics; unique keys and no orphan foreign keys; programme and queue totals against independently derived values; GMT/BST conversion around 25 Oct 2026; no PII columns in Gold; and a re-run giving identical results.

`tests/test_silver_contacts_dq` covers: 112 contacts (92 inbound); the page overlap resolved to the later copy; the string `wait_time_s` cast; `+00:00` timestamps parsed; CT000044's hold nulled with the other fields kept; re-run and full refresh are no-ops; and every DQ count matching its expected value.

`tests/test_silver_learners` covers: version counts; SCD2 integrity (one current row each, no gaps or overlaps); edge cases (L0001, L0022, L0046, L0051, L0052); no raw reference in Silver; tokens stable, distinct and keyed (not a plain SHA-256); re-run and full refresh are no-ops; a late older version is inserted mid-history.

`tests/test_silver_sessions` covers: counts and status mix matching an independent count from the raw file; named edge cases (S00109 created after its cancel, S00060 deleted, `no show`, S00124 in 2062); a re-run and a full refresh are both no-ops; loading the newer half of the log before the older half gives the same result; a late older update can't resurrect a deleted session.

`tests/test_bronze` covers: row counts reconciled to source (69 / 256 / 115); re-run adds 0 rows; a re-sent file under a new name is skipped; `_record_key` is unique and metadata is never null; the page-3 schema change is captured; and the known data issues are still visible in Bronze.

## Assumptions
- The landing zone is immutable: a corrected extract arrives as a new file (new hash), never as an in-place overwrite.
- `learners.updated_at` values without a timezone (`yyyy-MM-dd HH:mm:ss`) are UTC, the same as the ISO values. This would be confirmed with the Bookings team.
- Sessions CDC `c` and `u` events carry the full row image.
- The API pages are a snapshot of one extract, so the overlap between pages is a paging artefact, not a real repeat call.

## With another day
_(to complete)_

## AI-use declaration
_(to complete. State which parts were AI-assisted and what you changed or rejected.)_
