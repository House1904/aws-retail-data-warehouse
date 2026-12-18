# Phase 10.16C — Historical manifest evidence

    python3 -m infrastructure.manifest_history plan
    python3 -m infrastructure.manifest_history audit

Keep the scheduler disabled and dispatcher paused. Plan is offline. Audit checks
the manual B001 staging run report and B002–B004 ETL executions, compares pinned
and latest raw S3 versions and approved hashes, and runs one Redshift audit SELECT.
Redshift proves the committed hash, sequence, rows and effective date only.
Missing execution history or mismatched versions require review. Never infer a
historical version from the latest object alone. The audit reports missing fields
without authorizing ACK or modifying the ledger. B005 remains quarantined.
