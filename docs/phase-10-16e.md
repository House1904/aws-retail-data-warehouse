# Phase 10.16E — Isolated terminal acknowledgment

    python3 -m infrastructure.sqs_replay_probe plan
    python3 -m infrastructure.sqs_replay_probe preview
    python3 -m infrastructure.sqs_replay_probe probe

Plan is offline. Preview checks the paused workshop and version backfill without
creating a queue. Probe creates a randomly named encrypted Standard queue in
Singapore, sends two synthetic messages and calls the local terminal ACK helper
with actual SQS receipts and versioned raw manifests. It simulates a missing B004
version and a conflicting B005 version in memory. Visibility is reset to zero
for redelivery. Only the new handle is acknowledged after checking the ledger.
Two empty polls are observations, not a guarantee against future duplicates.
This exercises neither the deployed Lambda role nor a real EventBridge delivery.
No Redshift queries, ledger writes or receives from the workshop queues.

The probe requests deletion in finally. If interrupted or cleanup fails, check
the printed PROBE_QUEUE_NAME and remove only that disposable queue after
confirming its name and account. Message retention does not delete the queue.
