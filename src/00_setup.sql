-- Databricks notebook source
-- Kestrel Learning lakehouse: one-off environment setup (run once per environment).
-- In production this is owned by the platform team / Terraform, not run by hand.
-- Free Edition note: if CREATE CATALOG is not permitted, use the default `workspace`
-- catalog and pass catalog=workspace to the ingest notebook.

CREATE CATALOG IF NOT EXISTS kl_dev;

CREATE SCHEMA IF NOT EXISTS kl_dev.landing COMMENT 'Raw files exactly as received from source systems/provided files';
CREATE SCHEMA IF NOT EXISTS kl_dev.bronze  COMMENT 'Raw, append-only copies of source records with ingestion metadata';
CREATE SCHEMA IF NOT EXISTS kl_dev.silver  COMMENT 'Cleaned, conformed, deduplicated, pseudonymised';
CREATE SCHEMA IF NOT EXISTS kl_dev.gold    COMMENT 'Star schema and daily operational metrics as sett by assignment';

-- Landing zone. Upload the source files into these sub-folders:
--   /Volumes/kl_dev/landing/raw/learners/learners.csv
--   /Volumes/kl_dev/landing/raw/sessions_cdc/sessions_cdc.jsonl
--   /Volumes/kl_dev/landing/raw/contacts/contacts_page_{1..4}.json
CREATE VOLUME IF NOT EXISTS kl_dev.landing.raw COMMENT 'Landing zone for source extracts';