# Phase 10.15B — Transactional warehouse procedures

Keep the scheduler disabled, dispatcher paused and manual writers stopped.
Start with a verified stage v2 replay and successful B001–B004 rehearsal.

    python3 -m infrastructure.auto_commit plan
    python3 -m infrastructure.auto_commit preview

Plan is offline. Preview runs the existing AWS baseline checks and prints DDL
headers and grants. Review the exact generated SQL in redshift/warehouse_commit.py
and its four existing warehouse plans. No CloudFormation change is included.

    python3 -m infrastructure.auto_commit install
    python3 -m infrastructure.auto_commit verify

Install uses two independent DDL transactions. The first creates the password-disabled
owner, mutex, specific grants and two invoker helpers. The second creates the
remaining helpers and the only workflow entry point. Check the statement ID on any
failure. A complete first group can be resumed after reviewing preview. Conflicting
object bodies, owners or unexpected subsets stop the installer. Catalog checks do
not prove the absence of additional grants. Review privileges separately before LIVE.

The SECURITY DEFINER entry serializes cooperating warehouse calls on its own
mutex. It checks the contiguous audit history against fixed demo manifests.
Committed batches return after audit checks. Fresh writes require commit intent,
the next sequence and one matching receipt including the run. Keep retries tied
to that staged run. The helpers execute with invoker privileges, use temporary
guards and write audit last in the same transaction as the dimension and fact
changes. Do not run manual writers in parallel.

Verify impersonates the workflow DB principal and sends verify intent only.
Its dummy run ID is unused for committed batches. The existing storage and
dispatch checks run again afterwards. This does not test fresh writes, IAM
orchestration or concurrent callers. Test those separately before enabling LIVE.
Do not erase existing warehouse data or reset ledger state to test fresh loads.
