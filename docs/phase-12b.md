# Phase 12B – Empty queue integration test

Run python3 -m infrastructure.empty_tick plan then preview. Review a CREATE change
set for ws-retail-activation-sandbox using infrastructure/activation_sandbox.json,
SandboxMode=PAUSED and CAPABILITY_IAM. Expect Consumer, Ledger, Logs, Queue, Role.
Use a fresh stack. Keep producers away from the sandbox queue throughout.

After CREATE_COMPLETE run python3 -m infrastructure.empty_tick probe once.
Four synchronous sandbox Lambda calls should return PAUSED, EMPTY, EMPTY, PAUSED.
The two LIVE calls use the real dispatcher code against a test queue and table.
The test checks for absent lock and ledger after each call. Counts are approximate.
The sandbox receives a conditional PROBE#EMPTY#12B record after the sequence.
Use python3 -m infrastructure.empty_tick verify to inspect that evidence without
invoking Lambda again. The main dispatcher remains paused and scheduler disabled.

If interrupted during an update, run python3 -m infrastructure.activation_sandbox rollback
and verify sandbox PAUSED before retrying. Do not reset main resources. A failed
probe can leave partial evidence. Inspect before retrying. Retain the paused
sandbox for the next replay exercise or delete only ws-retail-activation-sandbox
if stopping here. The test does not demonstrate production IAM or fresh ingestion.
