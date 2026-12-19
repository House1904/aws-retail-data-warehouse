# Phase 12D.5 – Controlled B005 dispatch

Keep both E2E stacks. Run from the project root in ap-southeast-1.
The main dispatcher stays PAUSED with its schedule DISABLED. No SQL.
Only the isolated consumer receives a synthetic S3 event via its own SQS queue.
The workflow invokes the real validator, starts one additional billable Glue job
and reads the fresh quarantine report. There is no automated B004 commit here.

1. Run `python3 -m infrastructure.e2e_run plan` offline.
2. Run `python3 -m infrastructure.e2e_run preview` in CloudShell before starting.
3. When ready to incur Glue charges run `python3 -m infrastructure.e2e_run start` once.
4. Repeat `python3 -m infrastructure.e2e_run status` until SUCCEEDED.
5. Run `python3 -m infrastructure.e2e_run finish` to check the evidence, finalize
   and acknowledge the redelivered message. Save B005_REDELIVERY_ACK_OK.
6. Run `python3 -m infrastructure.e2e_run verify` for a read-only final check.
   Expect three successful runs, nine non-temp objects, one sandbox execution,
   rev 6, four committed, five errors, no lock and zero queue counters.
   Check MAIN_UNCHANGED too. Queue counters alone cannot prove an ACK.

After interruption always inspect status first. Never repeat start or send a
second message. For rev 4 with a known queued message, or a STARTING lock,
finish can resume the existing handoff. Check status again before finalizing.
For STARTED wait for SUCCEEDED. For rev 6 with no lock and a pending redelivery,
finish can collect the ACK. If the queue is already empty use verify and
record any missing ACK evidence separately. If delivery is uncertain, the seed
exists without a message, the workflow failed, or a lock looks unexpected,
preserve both stacks and inspect before changing anything. Do not clear locks.
Use a single operator. After launch the old two-run and empty-sandbox checks
are no longer applicable. Keep the original receipts and reports intact.
