# Phase 12D.1 – Isolated ETL outputs

Run python3 -m infrastructure.e2e_storage plan locally and preview on CloudShell.
Review a CREATE change set for ws-retail-e2e-storage using infrastructure/e2e_storage.json
with CAPABILITY_IAM. Expect only Scratch, GlueRole and RetailJob. Keep dispatch paused.
After creation run install once, then verify. Installation uploads the content-addressed
script with a create-only condition. If the key already exists, inspect with verify.

This step creates no triggers and starts no jobs. Later runs incur Glue compute charges.
Use only the approved B004 and B005 input versions. B001 supplies master IDs.
The role lists the raw bucket and reads objects under those three prefixes.
Output keys in the new bucket start with validated/ or quarantine/. The main quality
reader and warehouse procedures use other paths. Do not point the main workflow at
this job. Dedicated readers and isolated warehouse targets are separate steps.

Record the bucket physical ID and retain this stack through the E2E test.
Before final deletion verify ownership, archive the test evidence and empty only
this stack's scratch bucket. Never empty shared workshop buckets.
