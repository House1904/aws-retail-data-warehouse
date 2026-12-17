# Phase 09.2 — B005 data quality rejection

Use the project root, ap-southeast-1, paused dispatcher and disabled scheduler.
Keep the SQS event pending and the ledger committed through B004.

1. Run `python3 -m redshift.etl_b005 preview`. Confirm B005_ETL_PREVIEW_OK 5 files 7 rows. Existing reports or validated table output block the start.
2. After reviewing preview, run `python3 -m redshift.etl_b005 start` once. Glue compute is billable.
3. Run `python3 -m redshift.etl_b005 status`. While RUNNING, repeat only status. If start is uncertain check status before retrying. Stop on any mismatch.

The Quarantined state is a successful workflow terminal. Expect SUCCEEDED, QUARANTINED, 7 input rows, 0 output files and all 5 reference errors. Save the report key and run UUID from ETL_B005_QUARANTINE_OK. The report is stored in quarantine. The original CSVs stay in raw. Do not COPY B005 into Redshift. Ledger reconciliation and SQS acknowledgment are separate steps.
