# Phase 10.17D — Interrupted STARTING handoff

Keep the main scheduler disabled and the main dispatcher paused. This sandbox
tests recovery around StartExecution. It does not retry failed ETL, finalize,
acknowledge a queue message, write the main ledger or call Redshift.

    python3 -m infrastructure.recovery_sandbox plan
    python3 -m infrastructure.recovery_sandbox preview

In Singapore review a CREATE change set for ws-retail-recovery-sandbox using
infrastructure/recovery_sandbox.json and CAPABILITY_IAM. Expect six additions:
Consumer, Ledger, Logs, Role, Echo and EchoRole. No queue or schedule is needed.
Only the sandbox clone has MODE=LIVE. It has the same inline code as the paused
dispatcher. Its role can write only the sandbox lock and start only the sandbox
Standard Pass machine. The operator reads B004's versioned manifest and seeds
the sandbox ledger and slot. Wait for CREATE_COMPLETE.

    python3 -m infrastructure.recovery_sandbox probe
    python3 -m infrastructure.recovery_sandbox verify

Probe once on a fresh stack. The first fixture models a 120-second-old STARTING
claim with no execution. A tick starts B004. After verifying the handoff the
operator script conditionally restores only that sandbox lock to STARTING to
model lost confirmation. A second tick must reuse the exact execution. The
script records PROBE#RECOVERY in the sandbox after both replies, then verifies
one listed execution, matching input/output, unchanged main state and the
sandbox ledger at rev 4, committed 3, B004 IN_PROGRESS and lock STARTED.
Verify is read-only. No third tick. Wrong owner, changed input and timing
guards are covered locally. This is fault simulation, not a forced Lambda crash.

If interrupted, inspect the sandbox and logs. A missing marker is inconclusive.
Never edit the main lock. After capturing results remove the disposable stack.

    aws cloudformation delete-stack --stack-name ws-retail-recovery-sandbox --region ap-southeast-1
    aws cloudformation wait stack-delete-complete --stack-name ws-retail-recovery-sandbox --region ap-southeast-1
    python3 -m infrastructure.dispatch_preflight check
