# Phase 14D — Redshift access for QuickSight

Run the local plan first. Use CloudShell in Singapore for the remaining steps.
The main dispatcher stays paused. Redshift SQL can consume the daily compute allowance.

1. Run `python3 -m infrastructure.bi_access preview` to check the network, unused names and sales totals using SELECT queries.
2. Save a unique random password in your password manager (20–64 ASCII letters and digits with both cases and a digit). Run `python3 -m infrastructure.bi_access install` once. Enter it twice at the hidden prompts. Never put it in a command, screenshot or chat.
3. The installer repeats the preview, submits a single Data API batch and checks permissions and totals. A salted SHA-256 verifier goes to Redshift. Keep statement details private. After an interruption, inspect statement status before retrying. If creation finished, use `python3 -m infrastructure.bi_access verify` instead of installing again.
4. Use the private endpoint, SSL, port 5439, database `retail`, connection `ws-retail-bi-vpc` and user `ws_bi_reader` in QuickSight. Validate the actual login separately. Import `ws_bi.sales_v1` into SPICE. Expect 64,741 lines, 21,646 distinct bills, 129,270 units, revenue 8,028,706.30 and zero B005 rows.

The standard view uses historical surrogate keys. Only schema USAGE and view SELECT are granted directly. Existing database-wide PUBLIC privileges remain unchanged. Verification runs as the setup identity. If a check fails after creation, review grants before using the reader. The view and user are outside CloudFormation. After removing dependent BI assets, revoke the two grants, drop the view, drop the empty schema and drop the reader. Never use CASCADE.
