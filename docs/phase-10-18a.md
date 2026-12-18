# Phase 10.18A — Paused automation readiness audit

Run from the repository root after recovery sandbox deletion.

    python3 -m infrastructure.automation_readiness plan
    python3 -m infrastructure.automation_readiness audit

Plan builds the two local templates in memory. Audit reads the Singapore workshop
account using the operator session. It requires the existing preflight reads,
CloudFormation stack, resource and template reads, IAM ListRolePolicies,
ListAttachedRolePolicies and GetRolePolicy. It never invokes Lambda, starts
executions, consumes messages, writes the ledger or submits database queries.

Expect AUTOMATION_READINESS_AUDIT_OK READ_ONLY LIVE_BLOCKED. This means the
paused baseline matched. Stop on any mismatch or denied read and inspect the
reported resource. Do not enable the schedule, reset the ledger or grant broad
access to bypass checks. SQS counts are approximate. The two snapshots are
observations, not an atomic lock.

The baseline lacks ACCOUNT, QUEUE_URL and WORKFLOW_ARN in the dispatcher.
The dispatcher inline policy limits writes to PROBE#LOCK. Review pipeline key
conditions for claim, recovery and finalization, versioned manifest reads,
queue receive/delete and scoped workflow start/describe before live testing.
The five approved batches are already terminal. A fresh automated load still
needs isolated end-to-end evidence including failure and rollback.

Scope covers original dispatcher and commit templates, selected Lambda and
Scheduler settings, dispatcher role policy inventory and inline grants, queue
retention/encryption/redrive, workflow role binding and ASL, plus existing
preflight and manifest backfill checks. It does not compare deployed Lambda
bytes, simulate effective IAM, inspect all trust or resource policies, verify
EventBridge delivery or prove live readiness.
