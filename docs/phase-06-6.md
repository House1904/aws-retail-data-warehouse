# Phase 06.6 — Initial B001 warehouse load

Use the verified B001 staging tables in retail, ap-southeast-1. Keep the scheduler disabled and the dispatcher paused. Do not repeat Glue or COPY. The manifest hash comes from the B001 reference. Staging checks cover counts and sales totals, not a fresh cryptographic verification of all source data.

Run from the repository root.

1. Run `python3 redshift/warehouse_b001.py preview` offline.
2. Run `python3 redshift/warehouse_b001.py probe` in CloudShell. Expect WAREHOUSE_PROBE_OK. This uses temporary targets and reads staging and audit. All Redshift commands can consume compute.
3. After reviewing the results, run `python3 redshift/warehouse_b001.py apply` once to persist the initial load. Never run the SQL fragment separately. A single Data API batch locks the tables, checks empty targets and staging, builds 10 dimensions and 4 facts, checks metrics and writes audit.batch_commit last. A failed statement rolls back the batch. The subsequent verification runs separately.
4. Use `python3 redshift/warehouse_b001.py verify` for read-only verification. Expect WAREHOUSE_B001_OK. If interrupted, inspect the printed statement ID with `aws redshift-data describe-statement --id ID` before retrying. A matching committed B001 switches to verification. Other audit histories are rejected. This tool is only for the initial batch.

Expect 20,650 visits, 43,393 sales lines across 14,512 bills, 2,880 event rows and 87,660 store-days. Sales total 86,786 units and 5,375,027.24 in revenue. Event windows include both endpoints. A first purchase is evaluated per store and customer. Event totals can overlap.

Optional local test with DuckDB and the demo CSVs available under data/demo uses `python tests/probe_warehouse_local.py data/demo`. It adapts Redshift expressions and skips LOCK. It does not test AWS permissions, Redshift syntax or concurrency.
