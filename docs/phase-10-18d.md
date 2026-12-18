# Phase 10.18D — Validated B004 replay

Keep the scheduler disabled and main dispatcher paused. No stack changes.
Use the workshop operator session in ap-southeast-1 after sandbox cleanup.

    python3 -m infrastructure.validated_replay plan
    python3 -m infrastructure.validated_replay preview

Preview reads the completed demo, historical Step Functions evidence, S3
artifacts, workgroup settings and usage limit. It requires the original B004
run and replay history to remain available. No Lambda invocation or SQL yet.

    python3 -m infrastructure.validated_replay probe

Probe invokes the deployed Validator and Reader directly. The Reader receives
the reserved commit replay name for its verify branch. The operator checks the
three COPY manifest digests independently. Redshift Data API uses the managed
admin secret for catalog and storage checks. The replay batch switches local
session authorization to the workflow DB user, tests that identity, then calls
the installed stage and commit procedures with verify. This consumes Redshift
compute and can take locks. The daily limit is checked, not remaining capacity.

Expect B004_REAL_LAMBDAS_OK, B004_STAGE_COMMIT_VERIFY_OK and VALIDATED_REPLAY_OK.
Capture the statement ID. On timeout inspect that ID before any retry.
Check staging totals, warehouse metrics, audit count, zero stage receipts and
the main ledger before and after. These checks do not compare every row.

This is an operator-driven replay against existing data. It does not launch
Glue, exercise a fresh COPY or commit, consume SQS, test the real execution
role's IAM calls or start a new state machine execution. Keep automation off.
