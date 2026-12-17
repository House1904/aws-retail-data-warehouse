# Phase 10.10 — CALL from the main workflow

Keep the schedule disabled and dispatcher paused. From the repository root run
`python3 -m infrastructure.workflow_call preview`. The admin connection reads catalog
metadata and the existing procedure definition. Expect EXISTING_PROBE_VERIFIED and
WORKFLOW_CALL_PREVIEW_OK UPDATE_REQUIRED. Stop if the Phase 10.9 checks fail.

Review an UPDATE change set for ws-retail-workflow with infrastructure/workflow.json,
CAPABILITY_IAM and ParameterKey=WorkgroupArn,UsePreviousValue=true. Expect only
Workflow.DefinitionString to change, with no replacement. Use the generated template
for deployment. The ASL fragment alone is not the complete workflow.

After UPDATE_COMPLETE run `python3 -m infrastructure.workflow_call start` once.
Poll `python3 -m infrastructure.workflow_call status` until WORKFLOW_CALL_OK.
Inspect the execution history on failure. Do not retry start under another name.
Recheck `python3 -m infrastructure.redshift_permissions audit` after success.

The reserved execution workflow-call-v1 requires procedure_probe=true and no batch_id.
It performs the fixed CALL with the workflow role. It never takes SQL or credentials
from input. Catalog reads and the CALL consume compute. Success confirms invocation
of the identity probe only. Loading staging tables requires separate implementation.
