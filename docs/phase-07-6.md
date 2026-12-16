# Phase 07.6 — B002 reconciliation

Keep the scheduler disabled and Dispatcher paused. Do not run concurrent writers. Run from the project root in Singapore CloudShell. Each command checks Redshift and can consume compute. The tools do not start Glue or write warehouse tables.

1. Run `python3 -m redshift.reconcile_b002 preview`. Review the B001 and B002 audit and cumulative metrics checks. Expect RECONCILE_B002_PREVIEW_OK. No SQS receives.
2. After review, `python3 -m redshift.reconcile_b002 apply` repeats checks and conditionally appends B002 to the DynamoDB ledger. It preserves B001, increments the revision and requires the pipeline lock to be absent. A matching ledger skips writes. Redshift and DynamoDB are separate systems. On uncertainty check the ledger before retrying.
3. Run `python3 -m redshift.reconcile_b002 verify`. B003 READY indicates sequence eligibility only.
4. Only after reconciliation, run `python3 -m redshift.reconcile_b002 inspect` once. This receives at most one message for 60 seconds and increases its receive count. The demo redrive threshold is 5. Stop if no message appears, the count approaches that threshold, or the version, digest or source differs. Do not poll repeatedly.
5. If you choose to delete the verified notification, wait at least 60 seconds after inspection and run `python3 -m redshift.reconcile_b002 ack --token TOKEN` once using PREVIEW_TOKEN. It receives a fresh handle and checks identity again. Check queue and DLQ attributes afterwards. Do not purge either queue.

This manual helper does not integrate the ledger into the deployed Dispatcher. Keep scheduling disabled.
