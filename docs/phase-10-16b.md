# Phase 10.16B — Paused dispatcher integration

    python3 -m unittest discover -s tests
    python3 -m infrastructure.dispatcher_finish plan
    python3 -m infrastructure.dispatcher_finish preview

The only intended direct change is Dispatcher Code.ZipFile. Preview compares
the previous approved inline source hash and all other template properties.
Review an UPDATE change set on ws-retail-dispatcher with infrastructure/dispatcher.json
and CAPABILITY_IAM. Keep PAUSED and DISABLED. No new live permissions are included.
After the reviewed stack update completes run the following.

    python3 -m infrastructure.dispatcher_finish verify

Verify checks the deployed template and invokes the read-only audit path. The
live paths are tested locally with a simulated execution and mocked clients.
A STARTED slot is polled without receiving messages. Only authenticated matching
success evidence permits a conditional ledger update and lock deletion. A later
delivery with a fresh receipt must match the ledger version and raw manifest
before ACK. Legacy reconciled records missing a version require review. A failed
execution leaves the slot held. Do not enable scheduling or change mode manually.
Before LIVE, verify version evidence, IAM, retry timing, failure handling and
actual SQS redelivery in an isolated test environment.
