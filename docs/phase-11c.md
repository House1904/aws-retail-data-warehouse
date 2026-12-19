# Phase 11C — CloudWatch alarms

The previous inventory showed no project alarms and one confirmed email.
Use the Singapore workshop account. Keep dispatcher PAUSED and schedule DISABLED.

    python3 -m infrastructure.cloudwatch_alarms plan
    python3 -m infrastructure.cloudwatch_alarms preview

Both commands leave AWS unchanged. Preview expects no ws-retail- alarms and
checks the topic policy and confirmed subscription. Review a CREATE change set
for ws-retail-alarms using infrastructure/cloudwatch_alarms.json. Expect exactly
ten AWS::CloudWatch::Alarm additions. Review account costs before execution.
All ten actions are enabled at deployment. A transition to ALARM can send
email immediately. There are no OK, insufficient-data or remediation actions.

| Signals | Count | Threshold |
| --- | ---: | --- |
| Errors per ingestion, dispatcher, validator and quality reader Lambda | 4 | Sum >= 1 in 5 minutes |
| Dispatcher throttles | 1 | Sum >= 1 in 5 minutes |
| Workflow failures, timeouts and aborts | 3 | Each sum >= 1 in 5 minutes |
| Visible messages in manifest DLQ | 1 | Maximum >= 1 in 5 minutes |
| Oldest main queue message age | 1 | Maximum >= 900 seconds in 2 of 2 five-minute periods |

The age threshold is a workshop starting point. A deliberate pause with a backlog
can trigger it. Missing samples are non-breaching for idle workloads. Silence
does not prove pipeline health. B005 quarantine is a successful workflow outcome.
These alarms do not monitor business outcomes, missing scheduled runs, standalone
Glue jobs or Redshift usage directly.

After stack creation run the following commands.

    python3 -m infrastructure.cloudwatch_alarms verify
    python3 -m infrastructure.monitoring_baseline audit

Expect ten configured and ten linked alarms. Check the state counts separately.
Investigate ALARM and revisit persistent INSUFFICIENT_DATA. Verify does not
test email delivery. Review the relevant logs, workflow history or queue and
lock before any retry. Do not purge queues or clear locks to silence alarms.
Rollback only the dedicated alarm stack after review. The SNS stack is separate.

AWS references
- https://docs.aws.amazon.com/step-functions/latest/dg/procedure-cw-metrics.html
- https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-available-cloudwatch-metrics.html
- https://docs.aws.amazon.com/lambda/latest/dg/monitoring-metrics-types.html
- https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/alarms-and-missing-data.html
