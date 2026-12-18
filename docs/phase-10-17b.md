# Phase 10.17B — READY handoff to a Standard echo workflow

Use the paused demo account in Singapore. Run the offline plan and read-only preview.

    python3 -m infrastructure.ready_sandbox plan
    python3 -m infrastructure.ready_sandbox preview

Use a new CREATE change set for ws-retail-ready-sandbox with CAPABILITY_IAM and
infrastructure/ready_sandbox.json. Expect seven additions only. The clone uses
LIVE solely inside the sandbox. No schedule or event source mapping is created.
The Lambda can read the versioned B004 raw manifest and start only Echo.
Echo runs a single Pass with no task permissions. The main pipeline stays paused.

After CREATE_COMPLETE run probe once. Verify can be repeated without sending
another message, invoking Lambda or writing to the sandbox.

    python3 -m infrastructure.ready_sandbox probe
    python3 -m infrastructure.ready_sandbox verify

Only B001–B003 seed the isolated ledger. A synthetic event for B004 triggers
the real claim and StartExecution. Success leaves the sandbox at revision 4,
committed 3, B004 IN_PROGRESS and lock STARTED. This is intentional. Echo has
no ETL evidence. Do not invoke another tick to finalize or ACK. Inspect any
failure before cleanup. No sandbox records should be copied to the main table.

Remove the disposable stack after inspection, including after failed tests.

    aws cloudformation delete-stack --stack-name ws-retail-ready-sandbox --region ap-southeast-1
    aws cloudformation wait stack-delete-complete --stack-name ws-retail-ready-sandbox --region ap-southeast-1
    python3 -m infrastructure.dispatch_preflight check
