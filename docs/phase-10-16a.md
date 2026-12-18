# Phase 10.16A — Dispatcher completion rehearsal

Keep the dispatcher paused and the scheduler disabled. Run at the repository root.

    python3 -m infrastructure.finish_probe preview
    python3 -m infrastructure.finish_probe probe

Preview is offline. Probe checks the existing five-batch baseline, then creates a
synthetic STARTED claim and ledger under PROBE#FINISH#<uuid>#LOCK and #STATE
in ws-retail-control for each test. It exercises conditional failure for a stale
revision and a different owner, then repeats the same transaction token and
checks the final record and lock removal. Only B004 advances the synthetic
checkpoint. B005 stores quarantine evidence. Revisions are synthetic.

SQS deletion is mocked. Only queue attributes are read in preflight. Execution
results are simulated. No workflow starts, Redshift queries or CloudFormation
updates are needed. The test attempts conditional cleanup using its own probe ID
and verifies both keys are gone. Save the printed key on failure. Do not delete
pipeline keys. Live integration must obtain trusted DescribeExecution results,
read the ledger consistently after the transaction and use a fresh receipt for
the matching version. Keep failed or unconfirmed claims for review.
