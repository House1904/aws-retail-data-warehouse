# Phase 10.3 — Audit Lambda routing while paused

The generated dispatcher embeds the gate and decision function from the workshop. Regenerate with python infrastructure/build_dispatcher.py after changing these sources. The role gains GetItem for the pipeline ledger and lock plus GetObject on five raw manifests. Existing probe writes remain scoped to PROBE#LOCK.

Review an UPDATE change set for ws-retail-dispatcher. Expect DispatcherRole and Dispatcher modifications only, no replacements. Keep the schedule disabled and MODE=PAUSED. After deployment invoke the function manually with {"action":"audit"}. Check AUDIT_COMPLETE, revision 5, committed 4, four REPLAY decisions, B005 QUARANTINED and ready 0. Check each decision individually. A conflict can also have ready 0. A tick must still return PAUSED.

Audit uses current manifest versions and consistent ledger reads. It checks the slot and rereads the ledger, but is not a transaction or a live event test. The inactive dispatch path pins the event version, skips non-READY decisions and no longer deletes events on workflow start. There is no live IAM access to SQS, version-specific S3 reads or Step Functions. Before enabling, implement atomic claims, recovery from uncertain starts, outcome verification, durable acknowledgement and lock release. Never enable this template by changing MODE alone.
