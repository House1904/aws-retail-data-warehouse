# Phase 07.3 — B002 incremental ETL

Run from the repository root in Singapore CloudShell as AdminUser. Keep Scheduler disabled and Dispatcher paused. Do not poll SQS.

1. Run `python3 -m redshift.etl_b002 preview`. It reads the ledger, control settings and both raw batches. B001 supplies the master IDs for this fixed demo. Expect B002_ETL_PREVIEW_OK.
2. Run `python3 -m redshift.etl_b002 start` once to launch the existing Step Functions workflow and a billable Glue job. No infrastructure update is needed.
3. Run `python3 -m redshift.etl_b002 status` to inspect the same execution. If RUNNING, wait and repeat only status. On a timeout, failure or existing report, inspect execution history before any retry. No automatic rerun is provided.
4. Save the run and report_key from ETL_B002_OK for staging. Expect 5 Parquet files, 41,773 source rows and no errors. The script checks report counts, object sizes, hashes and Parquet signatures. The Redshift load and reconciliation are separate steps.

The helper does not consume SQS or update DynamoDB. It targets the current validation and Glue workflow only. Never use the B001 workflow probe to launch B002.
