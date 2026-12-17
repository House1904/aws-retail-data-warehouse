# Phase 10.8 — Verify the workflow database identity

Leave the scheduler disabled and dispatcher paused. Use the repository root in CloudShell.
Run python3 -m infrastructure.workflow_identity preview before deployment. The generated
workflow combines validate.asl.json with the fixed query from redshift_check.asl.json.
Validate the generated definition through preview. Inspect an UPDATE change set for
ws-retail-workflow with WorkgroupArn from preview and CAPABILITY_IAM. Expect only
WorkflowRole (policies and trust) and Workflow (definition), without replacement.

After UPDATE_COMPLETE run python3 -m infrastructure.workflow_identity start once.
Poll python3 -m infrastructure.workflow_identity status until WORKFLOW_IDENTITY_OK.
Run python3 -m infrastructure.redshift_permissions audit again. Require both DB_USER_FOUND
lines and zero checked privileges. Investigate mismatches before any grants.

Reserve workflow-identity-v1 for this single diagnostic. The query uses compute and can
provision a database user. The state machine fixes the SQL. IAM permits SQL submission
to the workgroup and regional statement status/result access. Restrict workflow edits
and execution access. No SQL grants or warehouse loads are performed by this probe.
