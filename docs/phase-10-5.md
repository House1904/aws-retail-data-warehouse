# Phase 10.5 — Durable Standard workflow handoff

This is an intermediate paused release. Only Dispatcher.Code should differ in the generated template. Do not enable scheduling or grant live permissions. Audit and tick in PAUSED remain unchanged.

The inactive path requires a pre-existing initialized ledger. After verifying the exact event version, it atomically records IN_PROGRESS and STARTING with the workflow ARN, execution name and serialized input. If the call times out, leave the reservation for inspection. On subsequent ticks, a STARTING slot is checked against the ledger and Standard execution without receiving another message.

An exact execution match records STARTED even if execution has already finished. This acknowledges only that it started. The returned status may be FAILED. No automatic commit, message deletion or STARTED lock release is implemented. When an execution is missing, wait until 60 seconds after reservation, retry the identical name and input through 900 seconds, then request review. These time bounds are workshop choices. A mismatch or permission failure must be investigated.

Run python -m unittest discover -s tests -v before reviewing the change set. Test isolated live recovery and add warehouse finalization before enabling the pipeline.
