# Phase 10.18B — Dispatcher bindings with scheduling disabled

Only for account 472158500761, ap-southeast-1. Run from the project root.

    python3 -m infrastructure.dispatcher_access plan
    python3 -m infrastructure.dispatcher_access preview

Preview requires the original 10.18A audit to pass. Review an UPDATE change
set for ws-retail-dispatcher using infrastructure/dispatcher_access.json and
CAPABILITY_IAM. Only Dispatcher.Environment and DispatcherRole.Policies should
change directly. Reject replacements and unexpected changes. Keep PAUSED and
DISABLED. The template grants real permissions when deployed, even while idle.
Review who can change Lambda code or configuration before deployment.

After UPDATE_COMPLETE run the following instead of the old baseline audit.

    python3 -m infrastructure.dispatcher_access verify
    python3 -m infrastructure.dispatch_preflight check

The new check compares the deployed template, runtime bindings, inline role
policy and the existing audit controls. It does not consume messages or prove
effective access. The state key permits Put and Update only in TransactWriteItems.
The lock needs standalone reservation, confirmation and release. StartExecution
targets the workshop machine. DescribeExecution covers only five pinned names.
No permission to send, purge or read the DLQ is added.

For rollback while still paused, inspect an UPDATE change set using the original
infrastructure/dispatcher.json. After reverting, run the 10.18A audit again.
Never delete the main stack. Do not reset the ledger or enable the scheduler.
