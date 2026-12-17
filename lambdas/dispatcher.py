"""V3 dispatcher. The generated template supplies APPROVED and deploys paused."""
import json
import os
import time

if __package__:
    from .dispatch_gate import classify

SLOT = 'LOCK#PIPELINE'
LEDGER = 'STATE#PIPELINE'


def reserve(table, key, owner, now):
    try:
        table.put_item(
            Item={'pk': key, 'owner': owner, 'phase': 'RESERVED', 'since': now},
            ConditionExpression='attribute_not_exists(pk) OR (#p = :r AND #t < :old)',
            ExpressionAttributeNames={'#p': 'phase', '#t': 'since'},
            ExpressionAttributeValues={':r': 'RESERVED', ':old': now - 120})
        return True
    except Exception as exc:
        if getattr(exc, 'response', {}).get('Error', {}).get('Code') == 'ConditionalCheckFailedException':
            return False
        raise


def release(table, key, owner):
    table.delete_item(Key={'pk': key}, ConditionExpression='#o = :o AND #p = :r',
                      ExpressionAttributeNames={'#o': 'owner', '#p': 'phase'},
                      ExpressionAttributeValues={':o': owner, ':r': 'RESERVED'})


def probe(table, owner, now):
    key = 'PROBE#LOCK'
    if not reserve(table, key, owner, now):
        return {'state': 'PROBE_BUSY'}
    try:
        if reserve(table, key, owner + '-second', now):
            raise RuntimeError('concurrent lock acquired')
    finally:
        release(table, key, owner)
    return {'state': 'PROBE_OK'}


def parse(body, account, bucket):
    event = json.loads(body)
    detail = event['detail']
    obj = detail['object']
    key = obj['key']
    batch = key.split('/')[0]
    version = obj.get('version-id')
    if (event['source'] != 'aws.s3' or event['detail-type'] != 'Object Created'
            or event['account'] != account or event['region'] != 'ap-southeast-1'
            or detail['bucket']['name'] != bucket or batch not in APPROVED
            or key != batch + '/manifest.json' or not isinstance(version, str)
            or version in ('', 'null')):
        raise ValueError('unexpected manifest event')
    return dict(batch_id=batch, bucket=bucket, key=key, version_id=version,
                expected_sha256=APPROVED[batch], sequence_no=int(batch[1:]))


def read_state(table, key):
    return table.get_item(Key={'pk': key}, ConsistentRead=True).get('Item')


def ledger(table):
    row = read_state(table, LEDGER)
    if not row or row.get('pk') != LEDGER or row.get('rev', 0) < 1:
        raise ValueError('Missing or invalid pipeline state')
    return row


def decision(row, s3, bucket, batch, version=None):
    request = dict(Bucket=bucket, Key=batch+'/manifest.json')
    if version is not None:
        request['VersionId'] = version
    obj = s3.get_object(**request)
    with obj['Body'] as body:
        data = body.read(32769)
    if len(data) != obj['ContentLength'] or len(data) > 32768:
        raise ValueError('Invalid manifest size')
    actual = obj.get('VersionId')
    if version is not None and version != actual:
        raise ValueError('Unexpected S3 version')
    return classify(row, APPROVED, batch, actual, data)


def audit(table, s3, bucket):
    if read_state(table, SLOT) is not None:
        return {'state': 'BUSY'}
    row = ledger(table)
    routes = {b: decision(row, s3, bucket, b) for b in sorted(APPROVED)}
    if ledger(table) != row or read_state(table, SLOT) is not None:
        raise RuntimeError('Control state changed during audit')
    return dict(state='AUDIT_COMPLETE', revision=int(row['rev']), committed=int(row['committed']),
                decisions=routes, ready=sum(v == 'READY' for v in routes.values()))


def dispatch(table, sqs, sf, env, owner, now, s3):
    if not reserve(table, SLOT, owner, now):
        return {'state': 'BUSY'}
    queue = env['QUEUE_URL']
    held = True
    try:
        messages = sqs.receive_message(QueueUrl=queue, MaxNumberOfMessages=1,
                                       WaitTimeSeconds=2).get('Messages', [])
        if not messages:
            return {'state': 'EMPTY'}
        msg = messages[0]
        data = parse(msg['Body'], env['ACCOUNT'], env['RAW_BUCKET'])
        row = ledger(table)
        route = decision(row, s3, data['bucket'], data['batch_id'], data['version_id'])
        if route != 'READY':
            return {'state': route, 'batch_id': data['batch_id']}
        if ledger(table) != row:
            raise RuntimeError('Control state changed before handoff')
        name = 'ws-' + data['batch_id'] + '-' + data['expected_sha256']
        data.update(owner=owner, execution_name=name)
        payload = json.dumps(data, sort_keys=True, separators=(',', ':'))
        # Never expire a reservation once a start may have reached Step Functions.
        held = False
        table.update_item(Key={'pk': SLOT},
            ConditionExpression='#o = :o AND #p = :r',
            UpdateExpression='SET #p = :s, execution_name = :n, payload_json = :b',
            ExpressionAttributeNames={'#o': 'owner', '#p': 'phase'},
            ExpressionAttributeValues={':o': owner, ':r': 'RESERVED', ':s': 'STARTING',
                                       ':n': name, ':b': payload})
        execution = sf.start_execution(stateMachineArn=env['WORKFLOW_ARN'], name=name,
                                       input=payload)['executionArn']
        if not execution:
            raise RuntimeError('unconfirmed handoff')
        # A start alone cannot confirm a durable warehouse outcome. Leave the event pending.
        return {'state': 'STARTED', 'execution': execution}
    finally:
        if held:
            release(table, SLOT, owner)


def handler(event, context):
    import boto3
    env = os.environ
    owner = context.aws_request_id
    now = int(time.time())
    table = boto3.resource('dynamodb').Table(env['TABLE'])
    if event == {'action': 'audit'} and env.get('MODE') == 'PAUSED':
        return audit(table, boto3.client('s3'), env['RAW_BUCKET'])
    if event == {'action': 'probe'}:
        return probe(table, owner, now)
    if (event != {'action': 'tick'} or env.get('MODE') != 'LIVE'
            or not env.get('WORKFLOW_ARN')):
        return {'state': 'PAUSED'}
    return dispatch(table, boto3.client('sqs'), boto3.client('stepfunctions'), env, owner, now, boto3.client('s3'))
