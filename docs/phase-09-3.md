# Phase 09.3 — Record B005 quarantine

Keep the dispatcher paused and scheduler disabled. Each command reads the existing execution, exact report, raw manifest and Redshift evidence. Redshift queries may consume compute. No command starts Glue or loads B005.

1. Run `python3 -m redshift.reconcile_b005 preview`. Expect 4 audit rows, 260148 staging rows and zero B005 staging rows. Review the proposed revision change.
2. Run `python3 -m redshift.reconcile_b005 apply`. The DynamoDB transaction requires an idle slot and unchanged prior state. It records the quarantine evidence and increments rev only. Repeating a matching apply skips the write.
3. Run `python3 -m redshift.reconcile_b005 verify`. Expect LEDGER_ALREADY_SYNCED and B005 QUARANTINED committed=4.
4. Run `python3 -m redshift.reconcile_b005 inspect` once. This receives one message for 60 seconds. Check the version and retain PREVIEW_TOKEN. Avoid console polling.
5. After visibility returns, use `python3 -m redshift.reconcile_b005 ack --token "$TOKEN"` once with the reviewed token. Check both queue counts after B005_DELETE_REQUEST_OK. Investigate a mismatch or missing message before retrying. Keep the quarantine report and raw objects.
