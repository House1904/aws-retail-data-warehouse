# Phase 10.17C — Dispatcher finalization sandbox

Keep the main dispatcher paused. Use only ws-retail-finish-sandbox in
ap-southeast-1. The local builder changes only the sandbox copy of the workflow
binding in the dispatcher code. The original Lambda and its template stay intact.
The probe uses real versioned raw manifest reads, SQS, DynamoDB transactions,
Lambda invocations and a Standard workflow. Pass states supply simulated report
keys and SQL results. No reports or warehouse data are created. No event source
mapping or schedule is installed. Manual ticks simulate the scheduler.

    python3 -m infrastructure.finish_sandbox plan
    python3 -m infrastructure.finish_sandbox preview

Review a CREATE change set using infrastructure/finish_sandbox.json and
CAPABILITY_IAM. Expect seven additions only. Wait for CREATE_COMPLETE.
Use one scenario per fresh stack. Never run both against one ledger.

## Successful finalization and quarantine

    python3 -m infrastructure.finish_sandbox probe
    python3 -m infrastructure.finish_sandbox verify

B004 and B005 each have one synthetic SQS send. The operator waits for an
execution and invokes the second tick. Subsequent ticks poll for redelivery
after the 12 second visibility window. The ACK check uses the Lambda response.
Only probe observes ACK. Verify checks execution evidence and durable state.
Expect B004 COMMITTED and B005 QUARANTINED with five errors, no lock, revision
7 and committed 4. The main revision remains 5.

## Intentional failure on a separate fresh deployment

After cleanup create a fresh stack using the same template and a new change set.

    python3 -m infrastructure.finish_sandbox failure
    python3 -m infrastructure.finish_sandbox verify-failure

B003 deliberately fails with SandboxFailure. The second tick must return REVIEW,
leaving B003 IN_PROGRESS and the STARTED lock for inspection. This tests failure
containment only. No automatic retry or repair is attempted.

## Cleanup after each scenario

If interrupted, inspect the sandbox before retrying. Verify commands are read-only.
Do not rerun a writer on a populated sandbox. Delete only the disposable stack
after collecting evidence. Wait for deletion and allow SQS name reuse before
creating the next stack.

    aws cloudformation delete-stack --stack-name ws-retail-finish-sandbox --region ap-southeast-1
    aws cloudformation wait stack-delete-complete --stack-name ws-retail-finish-sandbox --region ap-southeast-1
    python3 -m infrastructure.dispatch_preflight check
