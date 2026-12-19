# Phase 11E – CloudWatch email drill

Keep dispatch paused and scheduling disabled. Run python3 -m infrastructure.alert_drill
with plan then preview. Review a CREATE change set on ws-retail-alert-drill using
infrastructure/alert_drill.json. Expect only EmailDrill. The temporary eleventh
alarm may incur charges. Run the ten-alarm inventory only before and after the drill.

After stack creation wait for ready to pass. The test alarm uses an impossible negative
error count and treats missing data as non-breaching. No function invocation is needed.
Only with explicit operator approval, manually set ws-retail-test-email-11e to ALARM
once with a unique TEST ONLY reason. This requests a real notification to the current
confirmed recipient. Never change a production alarm or publish directly.

After automatic return to OK, use history. Match a successful SNS action to the test
time and check the matching message in the inbox separately. A successful action
alone cannot prove email delivery. This exercise tests notification routing only.
On failure inspect history and subscription status before considering a retry.

Save redacted evidence. Even if delivery failed, delete only the temporary stack
ws-retail-alert-drill, wait for deletion and run cleanup-check. Confirm the original
ten alarms and dashboard remain intact. Never commit email addresses or unsubscribe links.
