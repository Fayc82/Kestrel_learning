# Kestrel Learning – Operations lakehouse (Data Engineer assessment)

Databricks (Free Edition, serverless) · PySpark + SQL · Unity Catalog `kl_dev` · Delta · Bronze → Silver → Gold

## How to run
1. Run `src/00_setup.sql`. It creates the `kl_dev` catalog, the schemas and the `landing.raw` volume.
2. Upload `data/learners/*`, `data/sessions_cdc/*` and `data/contacts/*` into the matching folders under `/Volumes/kl_dev/landing/raw/`.
3. Run `src/bronze/01_bronze_ingest`, then `tests/test_bronze`.

## Bronze design (Exercise A1)
- **Faithful and replayable.** Every business field lands as `STRING`, plus `_raw` (the original line or record). Nothing is cleaned or deduplicated, so type drift can't break the load and Silver can always be rebuilt from Bronze.
- **Lineage metadata on every row:** `_source_system`, `_source_file`, `_source_file_hash`, `_source_file_modified_at`, `_source_row_number`, `_ingested_at`, `_batch_id`. API rows also carry `_api_page`, `_api_page_size` and `_api_next_page_token`.
- **Incremental:** only files whose SHA-256 content hash is not already in `bronze._ingestion_manifest` are read.
- **Idempotent, at two levels.** (1) The file-hash manifest means a re-run, or the same file re-sent under a new name, loads nothing. (2) Each row has a deterministic `_record_key = sha2(source|file_hash|row_number)`, inserted via `MERGE … WHEN NOT MATCHED`. A run that dies between writing data and updating the manifest can therefore be retried safely. The manifest is written last, and only after a per-file row-count reconciliation passes.
- **Schema drift:** `MERGE WITH SCHEMA EVOLUTION` adds new columns. Fields outside the contract are listed in `_unexpected_fields` and reported, never dropped. A changed CSV header fails the run, rather than risking mis-mapped columns.
- **Production API ingestion:** see `docs/api_ingestion_production.md` (OAuth2 service principal, token-based pagination with checkpointing, 429/`Retry-After`, exponential backoff with jitter).
- **Trade-off:** on a production lakehouse I would use Auto Loader (`cloudFiles`) inside a declarative pipeline, because its checkpoint gives exactly-once file tracking natively. Here I implemented the manifest explicitly, so the idempotency mechanism is visible and testable. Reading whole files (`binaryFile`) is fine at this scale; Auto Loader is what makes it scale.

## Data issues found (all preserved in Bronze, handled in Silver)
| Source | Issue | Handling (Silver) |
|---|---|---|
| learners | 69 rows for 52 learners: several versions each, and 2 exact duplicate rows (L0036, L0037) | Dedupe exact rows; SCD2 on `updated_at` |
| learners | `updated_at` in two formats (`…T…Z` and `yyyy-MM-dd HH:mm:ss`) | Parse both to UTC |
| learners | `learner_ref` missing (L0051) or containing spaces (L0029, L0031) | Strip spaces; validate Mod-11; quarantine invalid |
| learners | Phone numbers in mixed formats (`07…`, `+44…`, with spaces) | Normalise to E.164 |
| sessions CDC | Events out of order (`lsn` goes backwards 9 times in file order); 5 exact duplicate events | Order by `lsn`, latest wins; dedupe |
| sessions CDC | 3 deletes with null payload; 1 event with null `session_id` | Apply deletes; quarantine the null key |
| sessions CDC | Status `no show` vs `No-show`; `scheduled_start` in 2062 (S00124); learner `L0999` not in learners | Map to canonical status; quarantine the far-future date; flag the orphan learner |
| contacts | CT000085/086/025 appear on both page 2 and page 3; page 3 says `page_size` 31 | Dedupe on `contact_id` |
| contacts | Schema change: `disposition_code` from page 3; page 4 timestamps use `+00:00` instead of `Z` | Captured by schema evolution; parse both formats |
| contacts | `wait_time_s` sent as a string (`"11"`, `"41"`); `hold_time_s = -45` (CT000044) | Cast; quarantine negative durations |

## Testing
`tests/test_bronze` covers: row counts reconciled to source (69 / 256 / 115); re-run adds 0 rows; a re-sent file under a new name is skipped; `_record_key` is unique and metadata is never null; the page-3 schema change is captured; and the known data issues are still visible in Bronze.

## Assumptions
- The landing zone is immutable: a corrected extract arrives as a new file (new hash), never as an in-place overwrite.
- The API pages are a snapshot of one extract, so the overlap between pages is a paging artefact, not a real repeat call.

## With another day
_(to complete)_

## AI-use declaration
_(to complete. State which parts were AI-assisted and what you changed or rejected.)_
