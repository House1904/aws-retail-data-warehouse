# Phase 10.15A — Warehouse rehearsal

Run from the repository root with the v2 B004 replay already verified.
Keep the dispatcher paused and avoid concurrent manual loads.

    python3 -m redshift.warehouse_rehearsal preview
    python3 -m redshift.warehouse_rehearsal probe

Preview runs locally. Probe consumes Redshift compute and uses the existing
admin connection with the daily limit check. It reads the existing staging
rows in batch order, builds temporary copies of 11 sources, 10 dimensions,
4 facts and the audit table, and checks the existing SQL guards at each step.
Each batch runs in a separate transaction within one Data API session.
The session expires after 90 seconds of inactivity. On failure, keep the
statement ID and check the first failed SQL before retrying.

Expect TEMP_AUDIT_OK for 4 batches and 260148 source rows, 21646 bills,
129270 units and 802870630 revenue cents. WAREHOUSE_REHEARSAL_OK also
requires the live warehouse and dispatch checks to pass again. No B005 load,
permanent DML, deployment, queue acknowledgement or ledger update is included.
The probe does not validate production permissions, concurrency, fresh S3
COPY or a Step Functions warehouse commit.
