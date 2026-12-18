# Phase 10.18E — Controlled activation and rollback drill

Keep ws-retail-dispatcher PAUSED with its scheduler DISABLED. No real workflow
starts, Glue, Redshift or main queue receives. Only the disposable stack is
updated. Run in Singapore from the repository root.

    python3 -m infrastructure.activation_sandbox plan
    python3 -m infrastructure.activation_sandbox preview

Review a CREATE change set for ws-retail-activation-sandbox using
infrastructure/activation_sandbox.json, CAPABILITY_IAM and the default PAUSED
parameter. Expect five additions (Consumer, Role, Logs, Queue, Ledger).
No scheduler or event source mapping is created. The Lambda code matches
the dispatcher. The role can read B004/B005 manifest versions, consume only
the test queue and write only the sandbox lock. No Step Functions permissions.

After CREATE_COMPLETE run once on a fresh stack.

    python3 -m infrastructure.activation_sandbox probe

The operator needs permission to update this stack. Probe copies the completed
ledger into the sandbox and sends synthetic events. Two automatic CloudFormation
updates reuse this template and change only SandboxMode. Manual ticks check
PAUSED, LIVE B004 replay ACK, then PAUSED. A diagnostic receive checks the
B005 ID and receive count with visibility zero. One sandbox message is left
intentionally. PROBE#RESULT records the successful drill in the sandbox table.
Queue counts are approximate. Verify within the one-day retention window.

    python3 -m infrastructure.activation_sandbox verify

On interruption or error inspect stack status. Wait for in-flight operations
to settle, then run the idempotent recovery command even if main preflight
is unavailable. Automatic restoration in finally cannot cover process loss.

    python3 -m infrastructure.activation_sandbox rollback

Confirm PAUSED. Inspect failures before deleting the disposable stack. Do not
retry probe on a seeded table. Delete only ws-retail-activation-sandbox after
recording results. This deletes the retained synthetic message. Wait for
deletion, then run python3 -m infrastructure.dispatcher_access verify.
This drill does not demonstrate a fresh unattended warehouse load or activate
the main schedule.
