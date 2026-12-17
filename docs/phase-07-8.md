# Phase 07.8 — B003 ETL

Use AdminUser in Singapore CloudShell. Keep the dispatcher paused and the scheduler disabled. Leave SQS untouched. This manual helper does not change the deployed workflow or load Redshift.

1. Run `python3 -m redshift.etl_b003 preview` from the repository root. Check for B003_ETL_PREVIEW_OK 5 files 42248 rows. This checks the ledger through B002, the B001 master source and B003 raw objects. If a report exists, inspect status instead of starting again.
2. After reviewing preview, run `python3 -m redshift.etl_b003 start` once to launch the existing workflow with a billable Glue job.
3. Use `python3 -m redshift.etl_b003 status` to follow that execution. If RUNNING, repeat only status. Keep the run UUID and report key from ETL_B003_OK for the staging step. On failure inspect the execution before retrying.

B002 and B003 now share incremental_etl.py. The B002 module keeps its original execution name and CLI.
