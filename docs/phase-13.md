# Phase 13 – Glue Data Catalog and Athena

This is a snapshot of the four audited Glue runs in Singapore. The validated
bucket remains unchanged. Each of 24 partitions points to one exact run folder.
Never run MSCK REPAIR TABLE or a crawler on the parent prefixes. They may
discover retries. The tables represent source history, not current dimensions.
B004 contains changes to three dimension records. Joining all product versions
directly to sales can duplicate rows and misprice historical orders.

## Deploy

Run from the project root in CloudShell. Keep the dispatcher paused and its
schedule disabled. The existing principal needs Glue catalog and Athena
permissions plus S3 access to source and result objects. Check Lake Formation
permissions if applicable. No IAM policy, bucket or crawler is created here.

```bash
export AWS_REGION=ap-southeast-1
export STACK_NAME=ws-retail-analytics
export CHANGE_SET=ws-analytics-initial
python3 -m infrastructure.analytics plan
python3 -m infrastructure.analytics preview
aws cloudformation validate-template --template-body file://infrastructure/analytics.json --region "$AWS_REGION"
aws cloudformation create-change-set --stack-name "$STACK_NAME" --change-set-name "$CHANGE_SET" --change-set-type CREATE --template-body file://infrastructure/analytics.json --region "$AWS_REGION"
aws cloudformation wait change-set-create-complete --stack-name "$STACK_NAME" --change-set-name "$CHANGE_SET" --region "$AWS_REGION"
aws cloudformation describe-change-set --stack-name "$STACK_NAME" --change-set-name "$CHANGE_SET" --region "$AWS_REGION" --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType,Replacement]' --output table
```

Stop on errors. Review exactly 37 additions (one database, 11 tables, 24
partitions and one workgroup). No changes to existing resources are expected.
Only after review, execute the new stack and check live metadata.

```bash
aws cloudformation execute-change-set --stack-name ws-retail-analytics --change-set-name ws-analytics-initial --region ap-southeast-1
aws cloudformation wait stack-create-complete --stack-name ws-retail-analytics --region ap-southeast-1
python3 -m infrastructure.analytics verify
```

## Validate and analyze

Only the query action starts an Athena query. Charges for Athena, Glue catalog
and S3 may apply. The workgroup enforces a 100 MiB per-query scan cutoff and
SSE-S3 result storage in the existing query results bucket under athena/retail/.
This cutoff is not a spending cap. Record the query ID before leaving CloudShell.

```bash
python3 -m infrastructure.analytics query
```

Expect ATHENA_COUNTS_OK with 260148 rows across 24 files, 21646 sales rows
and 129270 units. The check reconciles each path, embedded batch ID, partition,
row count and per-batch unit total. If interrupted after obtaining a query ID,
use the following command with that ID instead of starting another query.

```bash
python3 -m infrastructure.analytics results --id YOUR_QUERY_ID
```

For a separate optional analysis in the Athena console select ws-retail-analytics,
AwsDataCatalog and ws_retail_validated. This query measures basket size by batch
without joining historical dimension rows. Save the result for the demo.

```sql
SELECT batch_partition, count(DISTINCT sales_id) AS bills,
       sum(quantity) AS units,
       round(CAST(sum(quantity) AS double) / nullif(count(DISTINCT sales_id), 0), 2) AS units_per_bill
FROM ws_retail_validated.sales_detail
GROUP BY batch_partition
ORDER BY batch_partition;
```

## Cleanup after the demo

Save evidence first. Check that no queries are running and no other catalog
objects have been added. Delete only the ws-retail-analytics stack when no
longer needed. This removes catalog metadata and the workgroup. If query history
or saved queries block workgroup deletion, review them before removing anything.
Keep source data and the shared results bucket. Review result objects by query
ID before deleting any output. Run the activation gate audit after cleanup.
