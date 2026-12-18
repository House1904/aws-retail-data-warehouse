# Phase 10.17A — Isolated Dispatcher Lambda

Run the offline plan, then preview on the paused account. Use only the stack
ws-retail-dispatch-sandbox in ap-southeast-1. Review a CREATE change set with
CAPABILITY_IAM and infrastructure/dispatcher_sandbox.json. Expect five additions:
Logs, Queue, Ledger, Role and Consumer. Never replace the dispatcher stack.

    python3 -m infrastructure.dispatcher_sandbox plan
    python3 -m infrastructure.dispatcher_sandbox preview

After CREATE_COMPLETE run the probe manually.

    python3 -m infrastructure.dispatcher_sandbox probe

The clone uses the same inline code with LIVE confined to the sandbox. It has
no schedule, event mapping or permission to start workflows. A dummy workflow
value blocks READY handoff. The operator seeds an empty sandbox ledger from
the completed demo and sends synthetic B004 and B005 events. The clone reads
two versioned raw manifests, locks its own table and acknowledges its own
queue. Empty polls and ACK responses do not guarantee exactly-once delivery.
This test covers terminal duplicates only. It does not load new batches.

Review failures before retrying. Remove the disposable stack after inspection,
including after a failed test, and check the original paused pipeline.

    aws cloudformation delete-stack --stack-name ws-retail-dispatch-sandbox --region ap-southeast-1
    aws cloudformation wait stack-delete-complete --stack-name ws-retail-dispatch-sandbox --region ap-southeast-1
    python3 -m infrastructure.dispatch_preflight check
