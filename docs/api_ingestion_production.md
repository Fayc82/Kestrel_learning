# Contact-centre API: how I would ingest it in production

For the take-home, the four API pages are given as files, and Bronze loads them as-is. In
production a small extractor job lands each page in the landing volume **unchanged**, and the
same Bronze notebook picks it up. Calling the API and loading the data stay separate steps, so
API failures never corrupt Bronze, and any page can be replayed from landing.

**Authentication.** OAuth2 client-credentials, using a dedicated service principal per
environment. The client secret lives in a Databricks secret scope (Key Vault-backed) and is
read with `dbutils.secrets.get`, so it never appears in code, logs or job parameters. Refresh
the token before it expires, and once on a 401 before failing.

**Pagination.** Follow `next_page_token` until it is null. Never compute page numbers, because
offset paging shifts when records are added mid-extract (which is likely why `CT000085`,
`CT000086` and `CT000025` appear on both page 2 and page 3). Write each response to
`landing/raw/contacts/run_date=YYYY-MM-DD/run_id=<uuid>/page_NNNN.json` before requesting the
next page, and record the last successful token. A failed run then resumes from its checkpoint
instead of starting over.

**Incremental window.** Request by `updated_since = last high-watermark − overlap` (for example
2 hours), not just `started_at`. Calls are updated after they start: wrap-up time and
disposition codes are added later. The overlap catches late updates, and the resulting
duplicates are expected. Silver deduplicates on `contact_id`, keeping the latest version.

**Rate limits.** Honour `429` responses and the `Retry-After` header. Keep a client-side
throttle under the published quota, and use a single extraction worker per endpoint so
parallel calls don't exhaust the quota.

**Retries.** Retry transient failures (timeouts, connection resets, 429, 5xx) with
exponential backoff plus jitter, capped at around 5 attempts. Don't retry 400, 401 after
refresh, 403 or 404: fail fast and alert. Retrying is safe because GETs are idempotent and
Bronze dedupes on content hash and record key.

**Contract checks per page.** Check that `data` is present, that `page_size` matches the
number of records (page 3 claims 31 records, the others 28), and flag any field outside the
expected schema (`disposition_code` arrived from page 3). New fields are captured, not
dropped, and raise an alert rather than failing the run.

**Observability.** Log pages fetched, records, retries, 429s and duration per run. Alert if no
successful extract has run within the freshness SLA, or if the volume is unusually high or low
compared with the same weekday.

**PII.** `phone_number` is personal data. Landing and Bronze are restricted to the pipeline
service principal and engineers on a need-to-know basis. Silver onwards masks or pseudonymises
it (see Exercise B2).
