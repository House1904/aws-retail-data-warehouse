# Phase 12E – One scheduled empty tick

Use ap-southeast-1. Keep ws-retail-dispatcher PAUSED and its schedule DISABLED.
The only stack to create or update here is ws-retail-scheduler-sandbox.
The Python CLI reads configuration and evidence only. No manual Lambda invocation,
queue send, Glue run or warehouse SQL is part of this drill.

1. Run python3 -m infrastructure.scheduler_sandbox plan and then preview.
2. Validate infrastructure/scheduler_sandbox.json and review a CREATE change set
   with CAPABILITY_IAM and default parameters. Expect eight additions. The
   sandbox consumer runs in LIVE mode against an empty dedicated queue. Its
   schedule is disabled. After stack creation run the same CLI with ready.
3. After ready passes, prepare an UPDATE change set with the previous template.
   Set When to a UTC minute ten minutes ahead using
   date -u -d '+10 minutes' +%Y-%m-%dT%H:%M:00 and ScheduleState to ENABLED.
   Expect a consumer environment update and a one-time schedule update.
   Review all changes. If less than three minutes remain before execution,
   discard the unexecuted change set and prepare a later time.
4. After the scheduled minute, use status and verify. Save SCHEDULED_EMPTY_OK
   with scheduled time, Scheduler execution ID and Lambda request ID.
   The receipt is conditional and does not prove exactly-once delivery.
   Check the sandbox Lambda logs for additional requests or errors.
5. To disarm, use a stack update with ScheduleState DISABLED and preserve When.
   Disabling cannot recall an invocation already sent. Inspect the sandbox
   before retrying. Never manually send a tick or clear the table to force success.
   After evidence capture, remove only the sandbox stack and repeat
   python3 -m infrastructure.activation_gate audit.

The one-time schedule does not exercise recurring scheduling, nonempty queues,
or main pipeline activation. The sandbox role cannot delete SQS messages,
access S3 or start workflows. Retention for the sandbox log group is one day.
