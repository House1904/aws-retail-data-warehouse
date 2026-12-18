"""Exercise terminal ACK against a disposable Standard queue, never the demo queues."""
import argparse
from copy import deepcopy
import json
import time
from urllib.parse import urlsplit
from uuid import uuid4

from infrastructure import dispatch_preflight as pre, manifest_backfill as backfill
from lambdas.dispatch_finish import acknowledge_terminal
from lambdas.validator import fetch
from redshift.reconcile_b001 import require

r = pre.r
PREFIX = 'ws-retail-probe-ack-'


def snapshot(session):
    pre.check(session)
    row = pre.controls(session)
    require(backfill.target(row) == row, 'Complete version backfill first')
    return row


def receive(sqs, url, mid, body):
    for _ in range(4):
        messages = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1,
            WaitTimeSeconds=3, VisibilityTimeout=20,
            MessageSystemAttributeNames=['ApproximateReceiveCount']).get('Messages', [])
        if messages:
            msg = messages[0]
            require(msg['MessageId'] == mid and msg['Body'] == body
                    and msg['ReceiptHandle'], 'Unexpected probe message')
            return msg['ReceiptHandle'], int(msg['Attributes']['ApproximateReceiveCount'])
    raise RuntimeError('Probe delivery timeout')


def exercise(session, sqs, url, row, batch):
    version = row['batches'][batch]['manifest_version']
    key = batch+'/manifest.json'
    blob, _ = fetch(session.client('s3'), pre.RAW, key, 32768, version)
    require(pre.classify(row, r.APPROVED, batch, version, blob) == pre.EXPECTED[batch],
            'Unexpected decision')
    body = json.dumps(dict(probe=uuid4().hex, batch=batch, version=version))
    mid = sqs.send_message(QueueUrl=url, MessageBody=body)['MessageId']
    first, count = receive(sqs, url, mid, body)
    simulated = deepcopy(row)
    if batch == 'B004':
        del simulated['batches'][batch]['manifest_version']
    else:
        simulated['batches'][batch]['manifest_version'] = 'mismatch'
    require(not acknowledge_terminal(sqs, url, first, simulated, r.APPROVED,
                                     batch, version, blob), 'Unsafe ACK')
    sqs.change_message_visibility(QueueUrl=url, ReceiptHandle=first, VisibilityTimeout=0)
    fresh, again = receive(sqs, url, mid, body)
    require(fresh != first and again > count, 'Expected fresh receipt')
    current = pre.controls(session)
    require(current == row, 'Ledger changed before ACK')
    require(acknowledge_terminal(sqs, url, fresh, current, r.APPROVED,
                                 batch, version, blob), 'ACK denied')
    print(batch, pre.EXPECTED[batch], 'ACK_BLOCKED_THEN_REDELIVERED_OK', count, again)


def run(session, action):
    require(action in ('preview', 'probe'), 'Invalid action')
    row = snapshot(session)
    if action == 'preview':
        print('SQS_REPLAY_PREVIEW_OK 1 temporary queue, 2 messages')
        return
    sqs = session.client('sqs')
    name = PREFIX + uuid4().hex
    print('PROBE_QUEUE_NAME', name, flush=True)
    url = sqs.create_queue(QueueName=name, Attributes={
        'SqsManagedSseEnabled':'true', 'MessageRetentionPeriod':'600',
        'VisibilityTimeout':'20'})['QueueUrl']
    require(urlsplit(url).path == '/'+r.ACCOUNT+'/'+name, 'Unexpected queue URL')
    try:
        time.sleep(1.1)
        attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['QueueArn'])['Attributes']
        require(attrs['QueueArn'] == f'arn:aws:sqs:{r.REGION}:{r.ACCOUNT}:{name}',
                'Unexpected queue ARN')
        for batch in ('B004', 'B005'):
            exercise(session, sqs, url, row, batch)
        for _ in range(2):
            require(not sqs.receive_message(QueueUrl=url, WaitTimeSeconds=3,
                    MaxNumberOfMessages=1).get('Messages'), 'Unexpected redelivery')
    finally:
        sqs.delete_queue(QueueUrl=url)
        print('PROBE_QUEUE_DELETE_REQUEST_OK', name)
    require(snapshot(session) == row, 'Review ledger after probe')
    print('SQS_REPLAY_PROBE_OK')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['plan', 'preview', 'probe'])
    action = parser.parse_args().action
    print('SQS_REPLAY_PLAN_OK isolated queue only')
    if action != 'plan':
        import boto3
        run(boto3.Session(region_name=r.REGION), action)
