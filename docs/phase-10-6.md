# Phase 10.6 — Isolated Step Functions to Redshift Data API check

Keep the existing schedule disabled and dispatcher paused. Run python3 -m infrastructure.redshift_check preview to validate the ASL, existing warehouse and daily usage limit. Preview uses AWS control-plane reads and validation only. It prints the workgroup ARN.

Create a separate ws-retail-redshift-check stack from infrastructure/redshift_check.json with WorkgroupArn set to the printed ARN and CAPABILITY_IAM. Expect only CheckRole and RedshiftCheck additions. Review the change set before execution.

After deployment, run python3 -m infrastructure.redshift_check start once, then python3 -m infrastructure.redshift_check status. The fixed identity-v1 execution name is for a single workshop test. Investigate any failure before starting a new execution. A query consumes compute and IAM authentication can create a database principal. The role may submit SQL to the specified workgroup. The definition fixes the query and accepts no SQL from the caller. No managed admin secret is passed to Step Functions. No table grants are made.

Success proves authentication and result retrieval only. Confirm the returned principal before designing database grants. Warehouse loading, finalization and live recovery remain separate.
