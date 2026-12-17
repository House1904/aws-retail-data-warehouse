# Phase 07.9 — B003 incremental staging

Use the project root in Singapore CloudShell. Keep the scheduler disabled and dispatcher paused. Preserve the SQS notification. Use the UUID returned by the B003 ETL status command as RUN.

1. Run `python3 -m redshift.stage_b003 preview --run "$RUN"`. This reads the control state, exact workflow execution, validated report, five Parquet objects and versioned raw manifest. Expect STAGING_B003_PLAN_OK with 42,248 rows. Preview does not query Redshift.
2. After verifying the UUID, run `python3 -m redshift.stage_b003 apply --run "$RUN"` once. It reads Redshift and conditionally publishes five COPY manifests in S3. These objects may persist after a failed SQL batch. In one locked Redshift batch the guards check audit, staging counts, keys and business totals around five COPY operations. An interrupted client should check the printed statement ID before retrying.
3. Run `python3 -m redshift.stage_b003 verify --run "$RUN"` to check the result. Expect STAGING_B003_OK, 42,248 rows, 21,512 units and 1,341,827.50 revenue. Matching staging metrics skip repeated COPY. Staging has batch IDs but no run IDs, so aggregates alone cannot prove exact file lineage.

B001 supplies product prices. Total staging becomes 260,145 rows. This tool expects audit through B002 only and does not change audit, dimensions, facts, DynamoDB or SQS. Both apply and verify use Redshift compute.

Optional local integration with DuckDB and PyArrow uses `python tests/probe_stage_b003_local.py data/demo`. It reads workshop CSVs, writes temporary Parquet files and substitutes local inserts for COPY. It skips Redshift locks and AWS permissions.
