"""One-off handling of the already committed B001 notification while paused."""
import argparse
import hashlib
import json
import re
import time
from lambdas.validator import fetch
from redshift import reconcile_b001 as r
from redshift.reconcile_b001 import require

QUEUE = 'ws-retail-manifests'
BUCKET = 'ws-retail-raw-' + r.ACCOUNT
KEY = 'B001/manifest.json'


def verify_event(msg, s3):
    event = json.loads(msg['Body'])
    require(event['source'] == 'aws.s3' and event['detail-type'] == 'Object Created'
            and event['region'] == r.REGION and event['account'] == r.ACCOUNT,
            'Unexpected event origin')
    detail = event['detail']
    obj = detail['object']
    require(detail['bucket']['name'] == BUCKET and obj['key'] == KEY, 'Unexpected object')
    version = obj.get('version-id')
    require(isinstance(version, str) and version.strip() and version != 'null', 'Missing version')
    data, _ = fetch(s3, BUCKET, KEY, 32768, version)
    require(hashlib.sha256(data).hexdigest() == r.wh.SHA, 'Manifest digest mismatch')
    manifest = json.loads(data)
    require(manifest['batch_id']=='B001' and manifest['sequence_no']==1, 'Wrong manifest')
    print('B001_MANIFEST_OK', version, r.wh.SHA)


def controls(session):
    r.paused(session)
    db = session.client('dynamodb')
    require(r.read(db, r.SLOT) is None, 'Pipeline locked')
    row = r.read(db, r.KEY)
    require(row is not None, 'Missing ledger')
    r.check(row)
    return row


def queue_client(session):
    from botocore.config import Config
    return session.client('sqs', config=Config(retries={'total_max_attempts':1}))


def run(session, action, token=None):
    require(action in ('preview','ack'), 'Invalid action')
    if action == 'ack':
        require(token and re.fullmatch('[0-9a-f]{64}',token), 'Expected preview token')
    require(session.region_name == r.REGION and
            session.client('sts').get_caller_identity()['Account']==r.ACCOUNT, 'Wrong AWS environment')
    before = controls(session)
    sqs = queue_client(session)
    url = sqs.get_queue_url(QueueName=QUEUE, QueueOwnerAWSAccountId=r.ACCOUNT)['QueueUrl']
    arn = sqs.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    require(arn == f'arn:aws:sqs:{r.REGION}:{r.ACCOUNT}:{QUEUE}', 'Wrong queue')
    conn = r.wh.db.connection(session.client('redshift-serverless'))
    require(r.wh.audit(session.client('redshift-data'),conn), 'Missing Redshift audit')
    print('B001_AUDIT_AND_LEDGER_OK')
    start = time.monotonic()
    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1, WaitTimeSeconds=10,
                               VisibilityTimeout=60, MessageSystemAttributeNames=[
                                   'ApproximateReceiveCount']).get('Messages',[])
    if not msgs:
        print('NO_MESSAGE_RECEIVED')
        return
    msg, = msgs
    print('MessageId',msg['MessageId'],'ReceiveCount',msg['Attributes']['ApproximateReceiveCount'])
    fingerprint = hashlib.sha256((arn+'\n'+msg['MessageId']+'\n'+msg['Body']).encode()).hexdigest()
    if action=='ack':
        require(token==fingerprint, 'Different message, no delete')
    verify_event(msg,session.client('s3'))
    require(controls(session)==before, 'Control state changed')
    if action=='preview':
        print('PREVIEW_TOKEN',fingerprint)
        print('REPLAY_B001_PREVIEW_OK')
        return
    require(time.monotonic()-start < 50, 'Visibility nearly expired, no delete')
    sqs.delete_message(QueueUrl=url,ReceiptHandle=msg['ReceiptHandle'])
    print('B001_DELETE_REQUEST_OK')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    actions = parser.add_subparsers(dest='action', required=True)
    actions.add_parser('preview')
    actions.add_parser('ack').add_argument('--token',required=True)
    args = parser.parse_args()
    import boto3
    run(boto3.Session(region_name=r.REGION),args.action,getattr(args,'token',None))
