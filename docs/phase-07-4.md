# Phase 07.4 — Incremental staging B002

Run from the repository root in Singapore, keeping the dispatcher paused and schedule disabled. This helper is for the B001 to B002 transition only.

1. Run `python3 -m redshift.stage_b002 preview`. It reads the exact named Step Functions execution from phase 07.3, validates its report, the five Parquet files and the versioned raw manifest. It does not start Glue, write to S3 or query Redshift. Save the UUID printed after STAGING_B002_PLAN_OK.
2. After reviewing the plan, set RUN to that UUID. Run `python3 -m redshift.stage_b002 apply --run "$RUN"` once. This uses Redshift compute. Five S3 COPY manifests are created conditionally. They can remain after a failed SQL batch. The batch locks and checks staging and audit, appends five tables, and checks counts, keys, units and revenue. B001 supplies the product prices. A failed SQL statement rolls back the batch. If interrupted, inspect the statement ID before retrying.
3. Run `python3 -m redshift.stage_b002 verify --run "$RUN"` for read-only checks. Expect B001 unchanged, 41,773 additional rows, 20,972 units and 1,311,851.56 additional revenue. A repeat apply with matching metrics skips COPY. Staging stores batch IDs, not run IDs. These checks do not prove byte-for-byte lineage of rows already present.

No SQS, DynamoDB, dimension, fact or audit writes. B002 still awaits warehouse commit. Optional offline test with DuckDB and PyArrow: `python tests/probe_stage_b002_local.py data/demo`. It substitutes Parquet reads for COPY and skips Redshift locks.
