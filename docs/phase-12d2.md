# Phase 12D.2 – Isolated Glue execution

Run python3 -m infrastructure.e2e_etl ACTION --batch B004 with plan and preview.
Only start requests paid Glue compute. Use it once after reviewing the target.
Check status until SUCCEEDED, then verify before repeating for B005.
B005 verification covers both runs. Use B005 for the combined check after starting it.
This sequence assumes the fresh 12D.1 job and bucket. Avoid concurrent operators.

The controller checks input hashes and uses the original manifest versions. It
reserves control/12d2/Bxxx.json in the scratch bucket before submitting each job.
If interrupted, inspect Glue history and this receipt. Do not delete receipts or
blindly retry. A reserved token with no matching run requires manual review.

Expected B004 output is a report and three single-row Parquet files. Verification
checks reported counts, paths, file sizes, PAR1 markers and digests, not decoded
column values. B005 must succeed with one quarantine report, seven rows, the
five expected errors and no files. Expect eight objects including the script and
two receipts, excluding temp/. Keep the isolated stack for subsequent steps.
No workflow, SQL or production queue consumption is part of this exercise.
