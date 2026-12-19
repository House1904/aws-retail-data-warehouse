# Phase 11A — Monitoring baseline

From the repository root in Singapore, after deleting the activation sandbox:

    python3 -m infrastructure.monitoring_baseline plan
    python3 -m infrastructure.monitoring_baseline audit

Plan is offline. Audit reuses the paused 10.18B checks. It adds metadata reads
for the four Lambda log groups, Step Functions logging, Glue job default metrics
arguments, CloudWatch alarms and dashboards, and SNS topic subscription counts.
Additional reads: logs:DescribeLogGroups, lambda:GetFunctionConfiguration,
glue:GetJob, cloudwatch:DescribeAlarms, cloudwatch:ListDashboards, sns:ListTopics,
sns:GetTopicAttributes. A denied read is an incomplete audit, not an empty inventory.
No event body, log stream, topic policy or subscriber address is printed.
SNS ListTopics enumerates regional names before filtering to project ARNs.

Record LAMBDA_LOG, WORKFLOW_LOG_LEVEL, GLUE_VERSION, PROJECT_INVENTORY and
REVIEW lines. The four Lambda log groups should match their default names and
seven-day retention. UNSET describes a missing Glue default argument only.
The inventory uses the ws-retail- prefix. Other names, indirect actions and
cross-account topics are outside the linkage count. linked_alarms counts enabled
alarms with a direct ALARM action to a project topic with at least one confirmed
subscription. This does not test delivery, coverage, subscriber type or permissions.
BASELINE_OK means inventory completed and log bindings and retention matched.
Zero alarms is a valid baseline. No notifications are sent and no stack,
Lambda invocation, Glue job run, SQS receive or Redshift query is created.
