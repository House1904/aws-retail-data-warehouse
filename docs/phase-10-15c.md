# Phase 10.15C — Step Functions warehouse call

Keep dispatch paused and the schedule disabled. Do not submit production
runs or run concurrent writers. The previous B004 stage replay and the
four commit verification calls must already have succeeded.

    python3 -m unittest discover -s tests
    python3 -m infrastructure.workflow_commit preview

Preview checks the staging or commit template, live definition, proposed ASL,
procedure catalog and current demo state. For UPDATE_REQUIRED create an UPDATE
change set on ws-retail-workflow using infrastructure/workflow_commit.json,
WorkgroupArn UsePreviousValue=true and CAPABILITY_IAM. Review Reader code and
Workflow definition plus any indirect references. Reject unrelated changes.
After UPDATE_COMPLETE rerun preview and require DEPLOYED.

    python3 -m infrastructure.workflow_commit start
    python3 -m infrastructure.workflow_commit status
    python3 -m infrastructure.workflow_commit verify

Start once. Poll status until WORKFLOW_COMMIT_REPLAY_OK before verify.
The fixed commit-replay-b004-v1 path reads existing B004 evidence. Both
procedures receive verify and no Glue job is submitted. Inspect execution
history on failure. Verify requires the two distinct finished statement IDs,
unchanged staging counts, empty receipt table and existing baseline checks.

Only the normal validated route supplies commit intent. A successful call can
represent an existing audit entry. Fresh production loads, ledger updates,
SQS acknowledgement and automatic recovery remain separate tests.
The 10.14 template remains the prior baseline. Regenerate the new template
with python3 -m infrastructure.build_commit after changing its sources.
