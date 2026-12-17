# Phase 08.5 — Reconcile B004 and acknowledge its queued event

Run from the repository root in ap-southeast-1 with the schedule disabled and dispatcher paused. Keep other writers stopped. Each action checks Redshift and may use compute.

1. Run `python3 -m redshift.reconcile_b004 preview`. Expect committed=3->4 and a revision increment, or LEDGER_ALREADY_SYNCED. Review any mismatch before proceeding.
2. Run `python3 -m redshift.reconcile_b004 apply` to conditionally advance DynamoDB after warehouse verification. The transaction checks the lock, revision and prior batch map. An already synchronized ledger skips the write.
3. Run `python3 -m redshift.reconcile_b004 verify`. Confirm LEDGER_ALREADY_SYNCED, B001 through B004 REPLAY and B005 READY. READY means eligible by sequence only.
4. Run `python3 -m redshift.reconcile_b004 inspect` once. This receives one message, increases its receive count and hides it for 60 seconds. Check B004_MANIFEST_OK against the workflow version and keep the PREVIEW_TOKEN.
5. After visibility returns, run `python3 -m redshift.reconcile_b004 ack --token "$TOKEN"` once with the reviewed token. Only ack requests deletion. Check both queues after B004_DELETE_REQUEST_OK. On a mismatch, timeout or NO_MESSAGE_RECEIVED, investigate before retrying. Avoid polling in the console or purging the queue.
