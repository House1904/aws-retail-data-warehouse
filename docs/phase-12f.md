# 12F – Check the fixed automation scope and analytics inputs

The main scheduler remains disabled and the dispatcher paused. The five-batch
contract accepts only B001 through B005. The load procedures cover B001–B004.
B005 is a deliberate quality failure. The one-time scheduler test used an empty
queue and provides no evidence of a scheduled load of a new valid batch.

Run `python3 -m infrastructure.catalog_sources plan` offline, then
`python3 -m infrastructure.catalog_sources audit` in Singapore CloudShell.
The audit reads the main configuration, ledger, historical workflow outputs,
reports and validated Parquet files. AWS read requests may incur charges.
It does not start a job, issue SQL, receive messages or change any resource.
Keep all four SOURCE_OK lines for the Glue partitions. Only register these
exact run directories. Scanning the parent table prefixes can double count
retries. The row counts come from reports, pending an Athena count check.
If an execution is unavailable or a check fails, investigate before proceeding.
Never substitute the latest S3 run or reset the main ledger.
