# Phase 12D.3 – Temporary Redshift warehouse

Use python3 -m infrastructure.e2e_warehouse plan and preview. The latter rechecks
both Glue runs, discovers the namespace default CopyRole and refuses a policy name
collision. Use the printed ScratchBucket, CopyRoleName and RunId as parameters of
a CREATE change set for ws-retail-e2e-copy with CAPABILITY_IAM. Review the
single ScratchRead resource. Deployment grants the existing shared Redshift
role bucket listing and location plus GetObject on just three B004 keys.
This is a temporary expansion of role access. No new workgroup or role is needed.

After creation use verify to check the stack and policy before probe.
Only probe submits SQL and consumes Redshift capacity. Keep the daily cap.
B001 through B003 come from existing staging. The session rebuilds temporary tables,
loads three fresh B004 Parquet files directly from the isolated bucket and checks
the values, dimensional history, totals and temporary audit. B005 stays excluded.
Existing warehouse metrics, staging and the main ledger are checked afterwards.
This is a manual rehearsal under the Data API admin connection. It does not prove
the workflow role or a fully automated end-to-end execution.

After saving evidence, remove only ws-retail-e2e-copy to revoke the temporary grant.
Confirm policy absence with preview. Retain ws-retail-e2e-storage for later work.
