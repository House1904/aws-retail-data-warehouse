# Phase 10.4 — Atomic claim before workflow handoff

This module is staged for later integration. No Lambda deployment or scheduler change.
Run `python3 -m infrastructure.claim_probe preview` to build an offline plan.
The optional CloudShell command `python3 -m infrastructure.claim_probe probe` creates two temporary items under PROBE#CLAIM# plus a random UUID in ws-retail-control. It uses a synthetic B005 manifest and a simulated four-batch history. It never reads the real ledger or calls SQS, Glue, Redshift or Step Functions.

The probe checks that a wrong owner or stale revision cancels the whole transaction. A matching reservation changes to STARTING while the ledger gains IN_PROGRESS. Repeating the same request token must leave the revision at 5 and committed at 4. It conditionally cleans up both items and checks absence before CLAIM_PROBE_OK. If interrupted, inspect only the printed probe keys and owner tags.

A successful claim does not prove a workflow started. Keep the schedule disabled and MODE paused. The next integration must reconcile uncertain starts using the stored name and exact payload before releasing any lock or acknowledging an event.
