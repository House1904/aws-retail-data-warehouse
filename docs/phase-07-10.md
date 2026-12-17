# Phase 07.10 — Warehouse B003

Use only after staging the 2024 demo. Keep Dispatcher paused and Scheduler disabled. Do not run other writers or poll SQS.

1. Run `python3 -m redshift.warehouse_b003 preview` locally. Expect 18 rehearsal and 14 load statements.
2. In Singapore CloudShell run `python3 -m redshift.warehouse_b003 probe`. The rehearsal checks staging and B001–B002 history and writes only temporary tables. New event keys are temporary negative numbers. Review WAREHOUSE_B003_PROBE_OK and totals.
3. After review, run `python3 -m redshift.warehouse_b003 apply` once. The locked transaction appends 720 events and four facts and writes B003 audit last. It uses the existing event IDENTITY. On an interrupted response check the printed statement ID and audit before retrying.
4. Run `python3 -m redshift.warehouse_b003 verify` to check the committed totals. Matching audit history skips writes. Expect WAREHOUSE_B003_OK. Probe, apply and verify use Redshift compute.

This fixed demo uses non-overlapping years and no new weather labels. The generator reuses 04_facts_b002.sql with the batch literal bound to B003. Never execute that SQL file separately. The lookup for first purchase per customer and store includes all years. The event-level counts sum to 389 in 2023 and 388 in 2024. The ledger remains at 2 until reconciliation. Do not use earlier batch-only verification tools once B003 commits.

Optional local rehearsal with DuckDB and CSVs uses `python tests/probe_warehouse_b003_local.py data/demo`. It checks rollback, compares historical rows, then runs all 18 queries in 02_checks.sql. It emulates identity generation and skips Redshift locks.
