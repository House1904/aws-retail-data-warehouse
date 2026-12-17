# Phase 10.9 — Redshift procedure access

Keep the dispatcher paused and scheduler disabled. Use AdminUser in Singapore with
the existing managed administrator connection. No CloudFormation update is needed.

1. Run `python3 -m infrastructure.procedure_access preview`. This uses compute for catalog
   reads. Confirm the two existing users, zero baseline privileges and the exact workflow
   user in the two proposed grants. Stop on unexpected existing objects.
2. Run `python3 -m infrastructure.procedure_access apply` once after reviewing the plan.
   It creates ws_etl and a fixed SECURITY INVOKER probe, revokes public access and grants
   only schema usage and procedure execution directly to the verified workflow user.
   The same Data API batch tests CALL with transaction-local session authorization.
   If a statement in the batch fails, the batch rolls back. Checks after batch completion
   are separate. On timeout check the statement ID before doing anything else.
3. Run `python3 -m infrastructure.procedure_access verify`. Expect WORKFLOW_DB_CALL_OK
   and PROCEDURE_ACCESS_OK. Existing objects are never replaced or repaired. Verify checks
   the probe body, signature, invoker mode and schema access of both users before CALL.

The baseline covers stg, dw and audit only. These checks do not inventory all other
principals or prove a live Step Functions CALL. No data is loaded. Do not add business
SQL to this probe. A loader needs separate reviewed privileges and ownership.
