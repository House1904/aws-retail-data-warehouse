# Phase 07.5 — B002 warehouse

Use this only for the approved 2023 demo after STAGING_B002_OK. Keep Scheduler disabled and Dispatcher paused. No other process should modify staging or the warehouse.

1. Run `python3 -m redshift.warehouse_b002 preview` offline.
2. Run `python3 -m redshift.warehouse_b002 probe` on Singapore CloudShell. Expect WAREHOUSE_B002_PROBE_OK. This uses Redshift compute, reads the real B001 warehouse and staging and writes only temporary tables. Temporary event keys are negative. Real inserts use the existing IDENTITY column.
3. Only after reviewing the rehearsal, run `python3 -m redshift.warehouse_b002 apply` once. The guarded Data API transaction locks tables, checks B001 and B002 staging, inserts new events and facts and writes audit last. If interrupted, check the printed statement ID before retrying. Verification is separate from commit.
4. Use `python3 -m redshift.warehouse_b002 verify` for read-only checks. A matching B002 audit skips reloading. Do not rerun the B001-only verification against the cumulative warehouse.

Expected totals are 3,600 events, 25,713 visits, 53,942 sales lines, 109,560 store-days, 18,053 receipts, 107,758 units and 6,686,878.80 revenue. First purchase per customer and store uses all available history. The 2023 event counts sum to 389. The demo contains no corrections, new weather labels or events spanning the batch boundary. This append-only SQL deliberately rejects overlapping years and key conflicts. Do not use the SQL fragment on its own.

DynamoDB remains at B001 until a separate reconciliation. This module never receives or deletes SQS messages. Keep scheduling disabled. Optional offline check with DuckDB and demo CSVs uses `python tests/probe_warehouse_b002_local.py data/demo`. It emulates Redshift functions and identity sequences and skips locking.
