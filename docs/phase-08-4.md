# Phase 08.4 — B004 dimension history

Keep other writers and the dispatcher paused. Start with B004 staged and B003 committed in both systems.

1. Run `python3 -m redshift.warehouse_b004 preview` locally. Expect 18 probe and 16 apply statements.
2. Run `python3 -m redshift.warehouse_b004 probe` in CloudShell. Temporary copies use a synthetic key for the new row. Expect WAREHOUSE_B004_PROBE_OK.
3. Only after reviewing the probe, run `python3 -m redshift.warehouse_b004 apply`. The transaction checks history, closes the three prior versions at 2025-01-01 (exclusive), inserts three current versions, checks historical joins and writes the audit row last.
4. Run `python3 -m redshift.warehouse_b004 verify`. A matching audit switches repeat runs to verification. If an execution is uncertain, inspect its statement ID before retrying.

Expect 6001 customers, 785 employees and 101 products including history. Current counts remain 6000, 784 and 100. Historical revenue stays at 802870630 cents. Reconcile DynamoDB and handle the SQS message separately.

Optional offline test with DuckDB: `python tests/probe_warehouse_b004_local.py data/demo`.
