# Phase 10.7 — Redshift permission baseline

Keep the schedule disabled and dispatcher paused. From the repository root in CloudShell run
`python3 -m infrastructure.redshift_permissions preview` to verify the demo, deployed roles,
identity-v1 result and workgroup limits without running SQL. Then run
`python3 -m infrastructure.redshift_permissions audit` to submit one catalog SELECT via the
existing administrator connection. This consumes Redshift compute. The secret stays with
the Data API and is never passed to either state machine.

CheckRole must match the successful execution. WorkflowRole is a candidate IAMR name until
verified by a real workflow connection. DB_USER_NOT_FOUND for it is acceptable at this stage.
Review any positive privilege before adding access. The baseline covers superuser status,
USAGE and CREATE on three schemas and six privileges on each of 26 tables.
It does not prove IAM authorization, column grants, procedure access or COPY permissions.

Keep CheckRole isolated. For loading, first confirm the real runtime identity. Prefer a
dedicated database role with USAGE and EXECUTE only on reviewed, fixed procedures.
Keep COPY and table writes with a restricted procedure owner. No GRANT, role creation,
workflow change or new execution is performed in this phase.
