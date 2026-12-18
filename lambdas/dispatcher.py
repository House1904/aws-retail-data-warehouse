"""V4 dispatcher. The generated template supplies APPROVED and deploys paused."""
import json
import os
import time

if __package__:
    from .dispatch_gate import classify
    from .dispatch_claim import prepare, request
    from .dispatch_finish import outcome, finish_request, acknowledge_terminal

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


def manifest(s3, bucket, batch, version=None):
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
    return actual, data


def decision(row, s3, bucket, batch):
    actual, data = manifest(s3, bucket, batch)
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


def execution_arn(workflow, name):
    if workflow.count(':') != 6 or ':stateMachine:' not in workflow:
        raise ValueError('Expected unqualified state machine ARN')
    return workflow.replace(':stateMachine:', ':execution:') + ':' + name


def confirm(table, slot, arn):
    table.update_item(Key={'pk': SLOT},
        ConditionExpression='#o=:o AND #p=:s AND execution_name=:n AND payload_json=:b',
        UpdateExpression='SET #p=:r, execution_arn=:a',
        ExpressionAttributeNames={'#o':'owner','#p':'phase'},
        ExpressionAttributeValues={':o':slot['owner'], ':s':'STARTING', ':n':slot['execution_name'],
            ':b':slot['payload_json'], ':r':'STARTED', ':a':arn})


def start(table, sf, workflow, slot):
    name, payload = slot['execution_name'], slot['payload_json']
    arn = execution_arn(workflow, name)
    try:
        result = sf.start_execution(stateMachineArn=workflow, name=name, input=payload)
    except Exception as exc:
        if getattr(exc, 'response', {}).get('Error', {}).get('Code')=='ExecutionAlreadyExists':
            return {'state':'CHECK_PENDING'}
        raise
    if result.get('executionArn') != arn:
        raise RuntimeError('Unconfirmed handoff')
    confirm(table, slot, arn)
    return {'state':'STARTED', 'execution':arn}


def encode_field(value):
    from boto3.dynamodb.types import TypeSerializer
    return TypeSerializer().serialize(value)


def complete_started(table, sf, env, slot, db):
    workflow = env['WORKFLOW_ARN']
    arn = execution_arn(workflow, slot['execution_name'])
    if (slot.get('pk') != SLOT or slot.get('execution_arn') != arn
            or slot.get('workflow_arn') != workflow or env['RAW_BUCKET'] != 'ws-retail-raw-'+env['ACCOUNT']):
        raise ValueError('Unexpected execution binding')
    found = sf.describe_execution(executionArn=arn)
    if found['status'] == 'RUNNING':
        return dict(state='IN_PROGRESS', execution=arn)
    if found['status'] != 'SUCCEEDED':
        return dict(state='REVIEW', execution=arn, status=found['status'])
    row = ledger(table)
    after = outcome(row, slot, found, APPROVED, workflow, env['ACCOUNT'])
    batch = json.loads(slot['payload_json'])['batch_id']
    tx = finish_request(env['TABLE'], row, slot, after, encode_field)
    # An ambiguous response is resolved on the next tick from the durable state.
    db.transact_write_items(**tx)
    return dict(state='FINALIZED', batch_id=batch, result=after['batches'][batch]['state'],
                committed=int(after['committed']), revision=int(after['rev']))


def recover(table, sf, env, now, db=None):
    slot = read_state(table, SLOT)
    if slot and slot['phase']=='STARTED':
        return complete_started(table,sf,env,slot,db)
    if not slot or slot['phase']!='STARTING':
        return {'state':'BUSY'}
    workflow = env['WORKFLOW_ARN']
    if slot.get('workflow_arn') != workflow:
        raise ValueError('Unexpected workflow')
    payload = slot['payload_json']
    event = json.loads(payload)
    batch = event['batch_id']
    row = ledger(table)
    entry = row['batches'][batch]
    name = 'ws-'+batch+'-'+APPROVED[batch]
    expected = dict(batch_id=batch, sequence_no=int(batch[1:]), bucket=env['RAW_BUCKET'],
                    key=batch+'/manifest.json', version_id=entry['manifest_version'],
                    expected_sha256=APPROVED[batch], owner=slot['owner'], execution_name=name)
    if (slot['execution_name']!=name or entry['owner']!=slot['owner']
            or entry['state']!='IN_PROGRESS' or entry['sha256']!=APPROVED[batch]
            or row['committed']+1!=expected['sequence_no']
            or payload!=json.dumps(expected,sort_keys=True,separators=(',',':'))):
        raise ValueError('Inconsistent claim')
    arn = execution_arn(workflow,name)
    try:
        found = sf.describe_execution(executionArn=arn)
    except Exception as exc:
        if getattr(exc,'response',{}).get('Error',{}).get('Code')!='ExecutionDoesNotExist':
            raise
        age = now-slot['since']
        if age < 60:
            return {'state':'CHECK_PENDING'}
        if age > 900:
            return {'state':'REVIEW'}
        if read_state(table,SLOT)!=slot or ledger(table)!=row:
            return {'state':'CHECK_PENDING'}
        return start(table,sf,workflow,slot)
    if (found['executionArn']!=arn or found['stateMachineArn']!=workflow or found['input']!=payload):
        raise ValueError('Execution mismatch')
    confirm(table,slot,arn)
    return {'state':'RECOVERED','execution':arn,'status':found['status']}


def dispatch(table, sqs, sf, env, owner, now, s3, db=None):
    if not reserve(table, SLOT, owner, now):
        return recover(table, sf, env, now, db)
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
        version, blob = manifest(s3,data['bucket'],data['batch_id'],data['version_id'])
        route, plan = prepare(row,SLOT,APPROVED,data['batch_id'],version,blob,data['bucket'],owner)
        if route in ('REPLAY','QUARANTINED') and msg.get('ReceiptHandle'):
            # Never persist receipt handles. Only acknowledge a freshly received duplicate.
            current = ledger(table)
            lock = read_state(table,SLOT)
            if not lock or lock.get('owner')!=owner or lock.get('phase')!='RESERVED':
                held = False
                return {'state':'CHECK_PENDING'}
            if current!=row:
                return {'state':'CHECK_PENDING'}
            entry = current['batches'][data['batch_id']]
            if not entry.get('manifest_version'):
                return dict(state='REVIEW',reason='MISSING_MANIFEST_VERSION',batch_id=data['batch_id'])
            if acknowledge_terminal(sqs,queue,msg['ReceiptHandle'],current,APPROVED,
                                    data['batch_id'],version,blob):
                return dict(state='ACKED',batch_id=data['batch_id'],decision=route)
            return dict(state='REVIEW',batch_id=data['batch_id'])
        if route != 'READY':
            return {'state':route,'batch_id':data['batch_id']}
        workflow = env['WORKFLOW_ARN']
        execution_arn(workflow,plan['name'])
        tx = request(env['TABLE'],plan,workflow)
        # A transport error may hide a committed transaction. Never release STARTING.
        held = False
        db.transact_write_items(**tx)
        return start(table,sf,workflow,dict(owner=owner,execution_name=plan['name'],payload_json=plan['payload']))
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
    return dispatch(table, boto3.client('sqs'), boto3.client('stepfunctions'), env, owner, now,
                    boto3.client('s3'), boto3.client('dynamodb'))
