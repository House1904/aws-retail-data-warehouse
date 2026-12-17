# Phase 08.3 — Stage the validated B004 run

Use the UUID from ETL_B004_OK as RUN. Keep the dispatcher paused and schedule disabled.

1. Run `python3 -m redshift.stage_b004 preview --run "$RUN"`. Confirm 3 files and 3 rows. Preview reads AWS metadata and objects without running SQL.
2. Run `python3 -m redshift.stage_b004 apply --run "$RUN"`. Three mandatory COPY manifests select the verified Parquet files. The SQL batch locks audit and staging tables and checks history before and after COPY. If SQL fails, manifests may remain in S3.
3. Run `python3 -m redshift.stage_b004 verify --run "$RUN"`. Expect STAGING_B004_OK and 260148 staging rows. Inspect mismatches before retrying. A matching complete load skips COPY.

Only customer, employee and product gain a row each. Keep the B001 versions for historical prices and attributes. No warehouse, audit, ledger or queue writes. This check targets the period before B004 warehouse commit.

Optional local rehearsal with DuckDB installed: `python tests/probe_stage_b004_local.py data/demo`.
