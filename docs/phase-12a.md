# Phase 12A – Paused deployment checks

Run python3 -m infrastructure.activation_gate plan locally and audit in Singapore CloudShell.
The audit reads the deployed dashboard, alarms, subscription, dispatcher, scheduler,
workflow, queue attributes, ledger, manifests and workgroup configuration. It makes
no SQL calls, Lambda invocations, queue receives or changes. SQS counts are approximate.
A configured daily limit cannot establish remaining capacity. Record email receipt
separately. The Phase 11E drill used a temporary alarm, subsequently removed.

Unit tests simulate a paused tick and an empty LIVE tick with fake clients.
The live branch can reserve and release LOCK#PIPELINE even for an empty queue.
The audit is a snapshot, not authorization to switch modes or proof of fresh ingestion.

All five approved demo batches are terminal. Replaying a message only exercises
acknowledgement. Do not reset the main ledger, remove B005 or submit unsupported B006.
For a fresh end-to-end test, isolate the input, queue, ledger, workflow execution
names and warehouse targets. Keep the main schedule disabled during preparation.
