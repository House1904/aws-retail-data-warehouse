"""Manual B004 reconciliation. Only apply writes DynamoDB. Only ack deletes a message."""
import argparse
import hashlib
import json
import re
import time
from lambdas.batch_state import decide
from lambdas.validator import fetch
from . import warehouse_b004 as wh, replay_b001 as queue, etl_b004 as etl
from .reconcile_b001 import require
from .reconcile_b002 import controls, fingerprint
from .reconcile_b003 import reconciled as prior_committed

r = wh.r
ACTIONS = ('preview','apply','verify','inspect','ack')


def reconciled(row):
    require(row and row.get('pk')==r.KEY and row.get('rev',0)>=1, 'Missing or invalid ledger')
    if row.get('committed')==3:
        require(prior_committed(row), 'Expected B003')
        return False
    require(row.get('committed')==4 and set(row['batches'])=={'B001','B002','B003','B004'}, 'Unexpected history')
    for key in ('B001','B002','B003','B004'):
        require(decide(row,key,r.APPROVED[key],r.APPROVED)=='REPLAY', 'Conflict '+key)
    require(decide(row,'B005',r.APPROVED['B005'],r.APPROVED)=='READY','B005 blocked')
    return True


def advance(db,row):
    from boto3.dynamodb.types import TypeSerializer
    require(not reconciled(row),'Already committed')
    encode=TypeSerializer().serialize
    entry=dict(sha256=wh.SHA,state='COMMITTED',owner='redshift-audit-reconcile')
    db.transact_write_items(TransactItems=[
        {'ConditionCheck':dict(TableName=r.TABLE,Key={'pk':{'S':r.SLOT}},
                               ConditionExpression='attribute_not_exists(pk)')},
        {'Update':dict(TableName=r.TABLE,Key={'pk':{'S':r.KEY}},
            ConditionExpression='#r=:rev AND #c=:three AND #b=:prior AND attribute_not_exists(#b.#id)',
            UpdateExpression='SET #b.#id=:entry, #c=:four, #r=#r+:one',
            ExpressionAttributeNames={'#r':'rev','#b':'batches','#c':'committed','#id':'B004'},
            ExpressionAttributeValues={':rev':encode(row['rev']),':prior':encode(row['batches']),
                                       ':entry':encode(entry),':one':encode(1),':three':encode(3),':four':encode(4)})}
    ])


def manifest_version(session):
    result=session.client('stepfunctions').describe_execution(executionArn=etl.EXEC)
    require(result['stateMachineArn']==etl.ARN and result['status']=='SUCCEEDED' and result['executionArn']==etl.EXEC,'Check ETL execution')
    event=json.loads(result['input'])
    version=event['version_id']
    require(event==etl.payload(version),'Unexpected workflow input')
    out=json.loads(result['output'])
    v,q=out['validation'],out['quality']
    require(v['batch_id']=='B004' and v['state']=='VALIDATED' and
            v['source_rows']==3 and v['file_count']==3 and v['profile']=='scd' and
            q['report_bucket']==etl.VALID and q['run']==out['etl']['run'] and
            q['report_key']==f"reports/B004/{q['run']}.json" and
            v['manifest_version']==version and v['manifest_sha256']==wh.SHA and
            (q['batch_id'],q['state'],q['rows'],q['file_count'],q['error_count'])==
            ('B004','VALIDATED',3,3,0),'Unexpected ETL result')
    return version


def verify_event(msg,version,s3):
    event=json.loads(msg['Body'])
    require((event['source'],event['detail-type'],event['account'],event['region'])==
            ('aws.s3','Object Created',r.ACCOUNT,r.REGION),'Wrong event origin')
    d=event['detail']
    key='B004/manifest.json'
    require((d['bucket']['name'],d['object']['key'],d['object'].get('version-id'))==
            (etl.RAW,key,version),'Different bucket, key or version')
    data,_=fetch(s3,etl.RAW,key,32768,version)
    require(hashlib.sha256(data).hexdigest()==wh.SHA,'B004 manifest mismatch')
    print('B004_MANIFEST_OK',version)


def handle_queue(session,row,token):
    version=manifest_version(session)
    sqs=queue.queue_client(session)
    url=sqs.get_queue_url(QueueName=queue.QUEUE,QueueOwnerAWSAccountId=r.ACCOUNT)['QueueUrl']
    arn=sqs.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    require(arn==f'arn:aws:sqs:{r.REGION}:{r.ACCOUNT}:{queue.QUEUE}','Wrong queue')
    start=time.monotonic()
    messages=sqs.receive_message(QueueUrl=url,MaxNumberOfMessages=1,WaitTimeSeconds=10,
            VisibilityTimeout=60,MessageSystemAttributeNames=['ApproximateReceiveCount']).get('Messages',[])
    if not messages:
        print('NO_MESSAGE_RECEIVED')
        return
    msg,=messages
    print('MessageId',msg['MessageId'],'ReceiveCount',msg['Attributes']['ApproximateReceiveCount'])
    digest=fingerprint(arn,msg)
    require(token is None or digest==token,'Different message, no delete')
    verify_event(msg,version,session.client('s3'))
    require(controls(session)==row,'Control state changed')
    if token is None:
        print('PREVIEW_TOKEN',digest)
        print('REPLAY_B004_PREVIEW_OK')
        return
    require(time.monotonic()-start<50,'Visibility nearly expired')
    sqs.delete_message(QueueUrl=url,ReceiptHandle=msg['ReceiptHandle'])
    print('B004_DELETE_REQUEST_OK')


def run(session,action,token=None):
    require(action in ACTIONS,'Invalid action')
    if action=='ack':
        require(token and re.fullmatch('[0-9a-f]{64}',token),'Expected inspect token')
    else:
        require(token is None,'Token only allowed for ack')
    require(session.region_name==r.REGION and session.client('sts').get_caller_identity()['Account']
            ==r.ACCOUNT,'Wrong AWS environment')
    row=controls(session)
    done=reconciled(row)
    require(done or action in ('preview','apply'),'Reconcile B004 first')
    conn=wh.base.db.connection(session.client('redshift-serverless'))
    api=session.client('redshift-data')
    if action in ('inspect','ack'):
        require(wh.committed(api,conn),'Missing B004 audit')
        handle_queue(session,row,token)
        return
    wh.run('verify',api,conn)
    require(controls(session)==row,'Control state changed')
    if not done:
        if action=='preview':
            print('PLAN_UPDATE STATE#PIPELINE committed=3->4 rev='+str(row['rev'])+'->'+str(row['rev']+1))
        else:
            advance(session.client('dynamodb'),row)
            final=controls(session)
            require(reconciled(final) and final['rev']==row['rev']+1 and
                    all(final['batches'][b]==row['batches'][b] for b in ('B001','B002','B003')),'Check ledger after write')
            print('LEDGER_UPDATED')
    else:
        print('LEDGER_ALREADY_SYNCED')
    if action=='preview':
        print('RECONCILE_B004_PREVIEW_OK')
    else:
        print('B001 REPLAY')
        print('B002 REPLAY')
        print('B003 REPLAY')
        print('B004 REPLAY')
        print('B005 READY')
        print('RECONCILE_B004_OK')


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=ACTIONS)
    parser.add_argument('--token')
    args=parser.parse_args()
    import boto3
    run(boto3.Session(region_name=r.REGION),args.action,args.token)
