# Phase 10.16D — Restore historical S3 version metadata

Use only on the paused workshop ledger after reviewing the 10.16C audit.
Keep other writers stopped. Run each command separately and review the output.

    python3 -m infrastructure.manifest_backfill plan
    python3 -m infrastructure.manifest_backfill preview
    python3 -m infrastructure.manifest_backfill apply
    python3 -m infrastructure.manifest_backfill verify

Plan is offline. Preview and verify check the paused environment and current
manifest versions without Redshift writes or queries. Apply repeats the historical
audit including one Redshift SELECT and checks the pinned versions. It needs
DynamoDB ConditionCheckItem on the lock and UpdateItem on the ledger.
The transaction requires an absent lock and unchanged batches, rev and committed.
Only the four version fields are set. Revision stays 5 for existing workshop
guards since this metadata repair makes no batch transition. B005 is unchanged.
No SQS acknowledgment or Lambda redeployment occurs. External checks are outside
the DynamoDB transaction. Stop on partial records, conflicts or changed evidence.
If the write outcome is uncertain, run verify and preview before any retry.
