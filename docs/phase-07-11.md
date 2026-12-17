# Phase 07.11 — B003 state reconciliation

Run from the repository root in Singapore CloudShell. Keep Scheduler disabled and Dispatcher paused. Do not run concurrent writers. All five commands query Redshift and may use compute. The helper does not launch ETL or write Redshift.

1. Run `python3 -m redshift.reconcile_b003 preview`. Check WAREHOUSE_B003_OK and the proposed change from committed 2 to 3. This reads the ledger and verifies the complete audit history and warehouse metrics. It does not receive SQS messages.
2. After review, run `python3 -m redshift.reconcile_b003 apply`. The conditional transaction checks the lock is absent, matches revision and previous batch data, then adds B003 without replacing B001 or B002. A matching ledger skips writes. Redshift and DynamoDB are separate systems. Check the ledger if interrupted.
3. Run `python3 -m redshift.reconcile_b003 verify`. Expect RECONCILE_B003_OK. B004 READY means it is next in sequence.
4. Only after synchronization, run `python3 -m redshift.reconcile_b003 inspect` once. It receives at most one message, hiding it for 60 seconds and increasing the receive count. It checks the exact workflow input version and S3 manifest checksum. Stop if the queue is empty, the count approaches the configured threshold of 5 or verification fails. Avoid repeated polling.
5. To delete the verified notification, wait at least 60 seconds after inspection and run `python3 -m redshift.reconcile_b003 ack --token TOKEN` with PREVIEW_TOKEN. It checks the message fingerprint and version again before requesting deletion. Check both the main queue and DLQ afterwards. Do not purge either queue.
