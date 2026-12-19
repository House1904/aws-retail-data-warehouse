# Phase 11B — SNS alarm destination

The initial Singapore inventory found no ws-retail- alarms, dashboards or
topics. The four Lambda log groups matched seven-day retention. The main
workflow had CloudWatch Logs off. Glue 5.0 had neither metrics flag in
DefaultArguments. These are observations from the 11A run.

    python3 -m infrastructure.sns_alerts plan
    python3 -m infrastructure.sns_alerts preview

Preview checks the paused deployment and refuses an existing project topic.
In account 472158500761, region ap-southeast-1, review a CREATE change set for
ws-retail-sns using infrastructure/sns_alerts.json. Expect exactly Alerts and
AlertsPolicy. No IAM role, alarm, endpoint, subscription or notification.
The CloudWatch service grant matches ws-retail-* alarms in this account and
region. Same-account IAM permissions are a separate authorization path.

After stack creation, before subscribing, run the following.

    python3 -m infrastructure.sns_alerts verify

For the workshop use one email inbox controlled by the operator. Separately
create an Email subscription in SNS for ws-retail-alerts when ready to receive
a confirmation email. Do not commit an address or share confirmation links.
Confirm in the mailbox, allow for propagation, then run the following.

    python3 -m infrastructure.sns_alerts check-email

This checks one confirmed email protocol subscription without printing the
endpoint. It does not check mailbox identity or delivery. Re-run the 11A audit
to see counts. With no alarms yet, zero linked alarms is expected.
The subscription is managed separately from CloudFormation. Before teardown
remove dependent alarm actions and unsubscribe the workshop endpoint.
