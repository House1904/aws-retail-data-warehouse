# Phase 10.12 — Temporary COPY under the workflow database identity

Keep the dispatcher paused and scheduler disabled. In AdminUser CloudShell run

    export AWS_REGION=ap-southeast-1
    export RUN=b2b0e8b2-c0c6-45be-a8e1-f5869daa4e40
    python3 -m redshift.copy_identity preview --run "$RUN"

Preview reads Redshift metadata using the existing admin connection and consumes compute.
Check the workflow user and default role against the deployed stack. Stop on
COPY_IDENTITY_BLOCKED or errors. Never grant privileges automatically. The 162 previous
checks did not cover database TEMPORARY or ASSUMEROLE for COPY.

Only after COPY_IDENTITY_PLAN_OK run

    python3 -m redshift.copy_identity probe --run "$RUN"

A single Data API batch switches identity for the transaction, calls the access probe,
copies the three existing manifests into temporary tables and checks the original B004
values. Admin queries verify storage before and after. Expect COPY_IDENTITY_OK.
No changes to grants, staging, warehouse or ledger. S3 keys are rechecked but not
version-pinned by COPY. This tests Redshift database permissions, not a live workflow
COPY. A positive privilege check alone cannot prove successful S3 access.
