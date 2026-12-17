"""Record the verified B005 rejection. Only ack can delete a queued event."""
import argparse
import hashlib
import json
import re
import time
from lambdas.batch_state import decide
from lambdas.validator import fetch
from . import warehouse_b004 as wh, replay_b001 as queue, etl_b005 as etl
from .reconcile_b001 import require
from .reconcile_b002 import controls, fingerprint

r = etl.r
ACTIONS = ('preview','apply','verify','inspect','ack')


def evidence(session):
    report = etl.run(session,'status')
    require(report is not None,'Wait for B005 execution')
    version = report['manifest_version']
    data,_ = fetch(session.client('s3'),etl.RAW,'B005/manifest.json',32768,version)
    require(hashlib.sha256(data).hexdigest()==etl.SHA,'Unexpected raw manifest')
    return dict(state='QUARANTINED',sha256=etl.SHA,owner='b005-quarantine-reconcile',
                manifest_version=version,run=report['run'],error_count=len(report['errors']),
                report_bucket=etl.QUARANTINE,report_key=f"reports/B005/{report['run']}.json")


def reconciled(row,entry):
    require(row and row.get('committed')==4,'Expected four committed batches')
    prior = dict(row,batches=dict(row['batches']))
    exists = 'B005' in prior['batches']
    if exists:
        require(prior['batches'].pop('B005')==entry,'Different B005 evidence')
    etl.check_ledger(prior)
    state = decide(row,'B005',etl.SHA,r.APPROVED)
    require(state==('QUARANTINED' if exists else 'READY'),'Unexpected B005 decision')
    return exists


def advance(db,row,entry):
    from boto3.dynamodb.types import TypeSerializer
    require(not reconciled(row,entry),'Already recorded')
    encode=TypeSerializer().serialize
    db.transact_write_items(TransactItems=[
        {'ConditionCheck':dict(TableName=r.TABLE,Key={'pk':{'S':r.SLOT}},
                               ConditionExpression='attribute_not_exists(pk)')},
        {'Update':dict(TableName=r.TABLE,Key={'pk':{'S':r.KEY}},
            ConditionExpression='#r=:rev AND #c=:four AND #b=:prior AND attribute_not_exists(#b.#id)',
            UpdateExpression='SET #b.#id=:entry, #r=#r+:one',
            ExpressionAttributeNames={'#r':'rev','#b':'batches','#c':'committed','#id':'B005'},
            ExpressionAttributeValues={':rev':encode(row['rev']),':prior':encode(row['batches']),
                                       ':entry':encode(entry),':one':encode(1),':four':encode(4)})}
    ])


def staging_sql():
    return ' UNION ALL '.join(
        f"SELECT CAST('{t}' AS VARCHAR(64)), COUNT(*), COUNT(CASE WHEN batch_id='B005' THEN 1 END) FROM stg.{t}"
        for t in sorted(wh.base.SRC))


def verify_storage(api,conn):
    wh.run('verify',api,conn)
    rows=wh.base.query(api,conn,staging_sql())
    expected=wh.stage.metrics(True)[0]
    actual={k['stringValue']:(n['longValue'],bad['longValue']) for k,n,bad in rows}
    require(actual=={t:(expected['total_'+t],0) for t in wh.base.SRC},'Unexpected staging counts')
    print('B005_STORAGE_OK 260148 staging rows, 0 B005 rows, 4 audit records')


def verify_event(msg,version,s3):
    event=json.loads(msg['Body'])
    require((event['source'],event['detail-type'],event['account'],event['region'])==
            ('aws.s3','Object Created',r.ACCOUNT,r.REGION),'Wrong event origin')
    d=event['detail']
    key='B005/manifest.json'
    require((d['bucket']['name'],d['object']['key'],d['object'].get('version-id'))==
            (etl.RAW,key,version),'Different bucket, key or version')
    data,_=fetch(s3,etl.RAW,key,32768,version)
    require(hashlib.sha256(data).hexdigest()==etl.SHA,'B005 manifest mismatch')
    print('B005_MANIFEST_OK',version)


def handle_queue(session,row,token):
    version=row['batches']['B005']['manifest_version']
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
        print('REPLAY_B005_PREVIEW_OK')
        return
    require(time.monotonic()-start<50,'Visibility nearly expired')
    sqs.delete_message(QueueUrl=url,ReceiptHandle=msg['ReceiptHandle'])
    print('B005_DELETE_REQUEST_OK')


def run(session,action,token=None):
    require(action in ACTIONS,'Invalid action')
    if action=='ack':
        require(token and re.fullmatch('[0-9a-f]{64}',token),'Expected inspect token')
    else:
        require(token is None,'Token only allowed for ack')
    require(session.region_name==r.REGION and session.client('sts').get_caller_identity()['Account']
            ==r.ACCOUNT,'Wrong AWS environment')
    row=controls(session)
    entry=evidence(session)
    done=reconciled(row,entry)
    require(done or action in ('preview','apply'),'Reconcile B005 first')
    conn=wh.base.db.connection(session.client('redshift-serverless'))
    api=session.client('redshift-data')
    verify_storage(api,conn)
    require(controls(session)==row,'Control state changed')
    if action in ('inspect','ack'):
        handle_queue(session,row,token)
        return
    if done:
        print('LEDGER_ALREADY_SYNCED')
    elif action=='preview':
        print(f"PLAN_UPDATE STATE#PIPELINE committed=4 rev={row['rev']}->{row['rev']+1} B005=QUARANTINED")
    else:
        advance(session.client('dynamodb'),row,entry)
        final=controls(session)
        require(final==dict(row,rev=row['rev']+1,batches=dict(row['batches'],B005=entry))
                and reconciled(final,entry),'Check ledger after write')
        print('LEDGER_UPDATED')
    if action=='preview':
        print('RECONCILE_B005_PREVIEW_OK')
    else:
        print('B005 QUARANTINED committed=4')
        print('RECONCILE_B005_OK')


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=ACTIONS)
    parser.add_argument('--token')
    args=parser.parse_args()
    import boto3
    run(boto3.Session(region_name=r.REGION),args.action,args.token)
