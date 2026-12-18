# Phase 10.18C — B005 quarantine integration

Run python3 -m infrastructure.quarantine_sandbox plan then preview.
Preview checks the deployed 10.18B baseline, B005 evidence location and ASL.
Review a CREATE change set for ws-retail-quarantine-sandbox with
infrastructure/quarantine_sandbox.json and CAPABILITY_IAM. Expect seven additions
only. Echo is the sandbox Standard workflow with two real Lambda tasks.
It invokes the existing validator and quality reader with the original B005
report. There is no Glue run, Redshift query, new report or scheduled trigger.
The old B005 regression check requires exactly one quarantine report.

After CREATE_COMPLETE run python3 -m infrastructure.quarantine_sandbox probe
once. A synthetic EventBridge-shaped message goes to a disposable queue.
Manual ticks invoke the sandbox Lambda with a sandbox-only workflow binding.
Allow time for SQS redelivery. Expect one execution, finalization at rev 6,
committed 4, five errors, lock removal and ACK. On interruption inspect history,
queue and ledger before retrying. Do not seed a partially used sandbox again.
Run python3 -m infrastructure.quarantine_sandbox verify for read-only checks.
Queue counts are approximate. Verify checks final state, not the ACK response.
Record probe output as well. Delete only ws-retail-quarantine-sandbox and wait
for deletion. Run python3 -m infrastructure.dispatcher_access verify again.

This does not exercise a fresh ETL, actual EventBridge delivery, production
dispatch permissions, or the validated warehouse branch. Keep main paused.
