# Phase 10.2 — Read-only dispatch preflight

Run `python3 -m infrastructure.dispatch_preflight check` in CloudShell after B005 reconciliation. Keep the scheduler disabled and the dispatcher paused.

This checks the completed ledger, lock, approximate queue counts, current workflow terminals, running executions and latest raw manifest hashes. B001–B004 use digest identity. B005 additionally checks the recorded version and report metadata. Expected decisions are four REPLAY and one QUARANTINED. The check does not consume events, invoke Glue, query Redshift or deploy Lambda. It is a snapshot and does not authorize enabling the scheduler.

The current dispatcher template grants probe access only. Before live scheduling, integrate the gate with version-pinned event reads, atomic claims, durable execution recovery, verified Redshift commits, quarantine handling and lock release. Exercise a new batch in isolation before enabling the live schedule. Never reset the existing ledger to simulate a fresh batch.
