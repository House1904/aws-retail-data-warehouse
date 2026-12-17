# Phase 08.2 — Validate B004 changes

Use the repository root in ap-southeast-1. Keep the scheduler disabled and dispatcher paused.
B001 through B003 must be committed. Leave the SQS message pending.

1. Run `python3 -m redshift.etl_b004 preview`. Expect `B004_ETL_PREVIEW_OK 3 files 3 rows`. This checks the approved B001 and B004 inputs without starting Glue.
2. After checking preview, run `python3 -m redshift.etl_b004 start` once. This starts a billable workflow. If a report exists or the start response is uncertain, check status.
3. Run `python3 -m redshift.etl_b004 status`. While RUNNING, repeat only status. Investigate failures before retrying. Expect ETL_B004_OK, zero errors and one row each for customer, employee and product. Record the run UUID and report key.

This step leaves the ledger at 3. Staging and SCD Type 2 changes in Redshift are separate steps.
