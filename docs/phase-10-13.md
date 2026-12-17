# Phase 10.13 — B004 temporary COPY from the main workflow

Keep scheduling disabled and dispatch paused. Run from the repository root as AdminUser
in Singapore. Run python3 -m infrastructure.workflow_copy preview. It reads Redshift
catalog metadata, checks historical evidence and verifies all 11 SQL strings against the
existing B004 run. Stop on mismatch. Expect WORKFLOW_COPY_PREVIEW_OK UPDATE_REQUIRED.

Review an UPDATE change set for ws-retail-workflow with infrastructure/workflow.json,
CAPABILITY_IAM and ParameterKey=WorkgroupArn,UsePreviousValue=true. Expect only WorkflowRole
policies (BatchExecuteStatement on the current workgroup) and Workflow definition, with
a possible dynamic role reference. No replacements. IAM permits batch SQL submission.
The workflow fixes all SQL and paths. Limit access to workflow updates and starts.

After UPDATE_COMPLETE run python3 -m infrastructure.workflow_copy start once. Poll
python3 -m infrastructure.workflow_copy status. On success run
python3 -m infrastructure.workflow_copy verify. Expect WORKFLOW_COPY_VERIFY_OK.
On failure inspect the execution and statement ID before considering any retry.

The reserved execution workflow-temp-copy-v1 uses the workflow identity directly.
The fixed batch calls the identity probe, creates four temporary tables, copies three
manifests and checks all three rows. No writes to permanent tables. The CLI uses the
existing admin connection for independent checks only. SQL consumes compute. S3 keys
are checked before start and during verify but are not version-pinned during COPY.
This workshop probe is tied to one run. It is not a general batch loader.
