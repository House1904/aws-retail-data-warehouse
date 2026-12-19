# Phase 11D — Retail operations dashboard

Use the Singapore workshop account after the 10 alarms and SNS subscription
are verified. Keep the dispatcher paused and scheduler disabled.

    python3 -m infrastructure.cloudwatch_dashboard plan
    python3 -m infrastructure.cloudwatch_dashboard preview

Preview requires no existing ws-retail- dashboard. Dashboards share a global
name space. Review a CREATE change set for ws-retail-dashboard with
infrastructure/cloudwatch_dashboard.json. Expect one AWS::CloudWatch::Dashboard
named ws-retail-operations. Review dashboard costs before execution.

    python3 -m infrastructure.cloudwatch_dashboard verify
    python3 -m infrastructure.monitoring_baseline audit

Expect 10 alarms, 1 dashboard, 1 topic and 10 linked alarms. Inspect the
dashboard visually in CloudWatch. The CLI compares the deployed body and
stack with the plan. It does not verify actual metric delivery or email.
Use the default 24-hour view, or select an earlier interval with a known run
if the pipeline is idle. Missing samples should not be interpreted as zeros.

Read alarm status first. Check queue depth, age and dead letters alongside
dispatcher throttles. Compare Lambda invocations with errors and workflow
starts with outcomes. Starts and completions can occur in different periods.
A successful workflow can include a quarantined batch. Check DynamoDB for
business state. No live ledger reads, logs queries or custom metrics are
embedded in the dashboard. Remove only the dedicated dashboard stack to
roll back. Alarm actions and the SNS topic are independent.
