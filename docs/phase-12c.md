# Phase 12C – Duplicate terminal events

Reuse the paused ws-retail-activation-sandbox from 12B. Do not recreate it.
Run python3 -m infrastructure.duplicate_tick with plan, preview, probe once, then verify.
Preview requires the 12B record on this stack and an empty sandbox queue with no
pipeline ledger or lock. Stop other sandbox producers. Probe copies the verified
main ledger to the disposable table using a conditional insert. The 12B verifier
expects no sandbox ledger, so use the 12C verifier after this point.

Two separate sends per batch carry identical event bodies including the event ID.
Each Lambda response must be ACKED with the expected route. Check ledger equality,
absence of lock and approximate counters after each response. Check a final EMPTY
tick and restore PAUSED before recording four distinct send IDs. These IDs identify
sends, not individual receipts. This exercises application duplicates, not forced
redelivery, concurrent delivery, or a fresh warehouse load.

If interrupted, run python3 -m infrastructure.activation_sandbox rollback.
Inspect the sandbox before retrying. A partial run can leave a ledger or messages.
Never purge the main queue or edit the main ledger. For a clean retry use a new
sandbox and repeat 12B. After verification save evidence, remove only the sandbox
stack, wait for deletion and rerun python3 -m infrastructure.activation_gate audit.
