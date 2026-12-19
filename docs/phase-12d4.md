# Phase 12D.4 – B005 dispatcher integration

Use python3 -m infrastructure.e2e_dispatch plan then preview. This phase validates
the original two isolated Glue runs, the removed temporary COPY grant and the
state machine definition. It does not submit a job. Use the printed ScratchBucket
as the sole parameter of a CREATE change set for ws-retail-e2e-dispatch using
infrastructure/e2e_dispatch.json and CAPABILITY_IAM. Review ten additions.
After deployment run verify before sending any event.

The sandbox has a separate SQS queue, DynamoDB table, dispatcher and STANDARD
workflow. Echo is the inherited logical ID of the state machine. It calls the
existing read-only manifest validator and the isolated ws-retail-e2e-etl job.
A separate reader verifies all five errors under quarantine/reports/B005/
for the fresh UUID. Only the sandbox copy of the dispatcher accepts this path.
It is LIVE with no schedule or event source mapping. Keep the main dispatcher
PAUSED and its schedule DISABLED. Never send input to the main queue.

For Phase 12D.5 use controlled ticks and a fresh execution. Budget one additional
paid Glue run and one report. After that, the strict two-run 12D.2 inventory
and pre-run verify are intentionally obsolete. Preserve the old reports and use
a combined three-run check. Do not retry a partial launch without inspection.
No Redshift branch is expected for B005. The prior B004 temporary warehouse
rehearsal remains separate evidence and does not establish automated commit.
