# Phase 10.11 — Temporary staging rehearsal

Keep the dispatcher paused and schedule disabled. In CloudShell use the original B004
run from the successful ETL execution. Never run stage_b004 apply for this rehearsal.

    export RUN=b2b0e8b2-c0c6-45be-a8e1-f5869daa4e40
    python3 -m redshift.copy_probe preview --run "$RUN"
    python3 -m redshift.copy_probe probe --run "$RUN"

Preview checks the workflow CALL result, B004 report, raw manifest, Parquet hashes,
existing COPY manifests and Redshift configuration without SQL. Expect COPY_PROBE_PLAN_OK.
Stop if the prior executions are unavailable or any check fails.

Probe uses the existing administrator connection and default COPY role. It consumes
compute. One Data API batch creates three temporary targets plus a guard, loads the
existing manifests and compares each complete row to committed B004 staging data.
A mismatch violates the guard constraint. Redshift and pipeline metrics are checked
around the rehearsal. Expect B004_TEMP_COPY_MATCH and COPY_PROBE_OK.

No persistent load, grant, Glue run, queue receive or ledger update. This exercises
SQL under the admin connection only. Workflow loader authorization remains separate.
S3 reads are checked before COPY and are not immutable version pins.
