"""Exercise mode changes on a disposable dispatcher. No main-stack updates."""
import argparse
import json
import time
from pathlib import Path
from uuid import uuid4

from infrastructure import dispatcher_access as access, dispatcher_sandbox as base
from infrastructure.dispatch_preflight import r, RAW
from redshift.reconcile_b001 import require

STACK = 'ws-retail-activation-sandbox'
URL = f'https://sqs.{r.REGION}.amazonaws.com/{r.ACCOUNT}/{STACK}'
PREFIX = f'arn:aws:cloudformation:{r.REGION}:{r.ACCOUNT}:stack/{STACK}/'
PATH = Path(__file__).with_suffix('.json')


def template():
    doc = base.template()
    doc['Parameters'] = {'SandboxMode':dict(Type='String',Default='PAUSED',
                                           AllowedValues=['PAUSED','LIVE'])}
    res = doc['Resources']
    for key,field in [('Consumer','FunctionName'),('Queue','QueueName'),('Ledger','TableName')]:
        res[key]['Properties'][field] = STACK
    res['Logs']['Properties']['LogGroupName'] = '/aws/lambda/'+STACK
    res['Queue']['Properties']['MessageRetentionPeriod'] = 86400
    env = res['Consumer']['Properties']['Environment']['Variables']
    env['MODE'] = {'Ref':'SandboxMode'}
    return doc


def plan():
    doc = template()
    require(len(PATH.read_bytes())<=51200 and json.loads(PATH.read_text(encoding='utf8'))==doc,
            'Review activation_sandbox.json')
    print('ACTIVATION_PLAN_OK 5 resources PAUSED NO_SCHEDULE')


def stack(cf):
    item = cf.describe_stacks(StackName=STACK)['Stacks'][0]
    sid = item['StackId']
    require(sid.startswith(PREFIX) and item['StackStatus'] in
            ('CREATE_COMPLETE','UPDATE_COMPLETE','UPDATE_ROLLBACK_COMPLETE'), 'Check sandbox stack status')
    raw = cf.get_template(StackName=sid,TemplateStage='Original')['TemplateBody']
    require((json.loads(raw) if isinstance(raw,str) else raw)==template(),'Sandbox template drift')
    mode = {x['ParameterKey']:x['ParameterValue'] for x in item['Parameters']}['SandboxMode']
    require(mode in ('PAUSED','LIVE'),'Unexpected mode')
    return sid,mode


def deployed(session, mode):
    cf = session.client('cloudformation')
    sid,current = stack(cf)
    require(current==mode,'Unexpected stack mode')
    ids = {x['LogicalResourceId']:x['PhysicalResourceId'] for x in
           cf.list_stack_resources(StackName=sid)['StackResourceSummaries']}
    require(set(ids)==set(template()['Resources']) and ids['Ledger']==ids['Consumer']==STACK
            and ids['Queue']==URL and ids['Role'].startswith(STACK+'-Role-'),'Wrong sandbox resources')
    cfg = session.client('lambda').get_function_configuration(FunctionName=STACK)
    env = dict(MODE=mode,TABLE=STACK,QUEUE_URL=URL,RAW_BUCKET=RAW,ACCOUNT=r.ACCOUNT,
               WORKFLOW_ARN='disabled-for-terminal-replay')
    require(cfg['State']=='Active' and cfg['LastUpdateStatus']=='Successful'
            and cfg['Role']==access.a.ROLE+ids['Role'] and cfg['Environment']['Variables']==env,
            'Check sandbox Lambda')
    return sid


def switch(cf, sid, mode):
    require(sid.startswith(PREFIX) and mode in ('PAUSED','LIVE'),'Unexpected mode change')
    cf.update_stack(StackName=sid,UsePreviousTemplate=True,Capabilities=['CAPABILITY_IAM'],
                    Parameters=[dict(ParameterKey='SandboxMode',ParameterValue=mode)])
    cf.get_waiter('stack_update_complete').wait(StackName=sid,WaiterConfig=dict(Delay=5,MaxAttempts=120))


def rollback(session, sid):
    cf = session.client('cloudformation')
    require(sid.startswith(PREFIX),'Invalid stack ID')
    status = cf.describe_stacks(StackName=sid)['Stacks'][0]['StackStatus']
    if status in ('UPDATE_IN_PROGRESS','UPDATE_COMPLETE_CLEANUP_IN_PROGRESS'):
        cf.get_waiter('stack_update_complete').wait(StackName=sid,WaiterConfig=dict(Delay=5,MaxAttempts=120))
    actual,mode = stack(cf)
    require(actual==sid,'Sandbox replaced')
    if mode=='LIVE':
        switch(cf,sid,'PAUSED')
    require(deployed(session,'PAUSED')==sid,'Rollback mismatch')
    print('SANDBOX_ROLLBACK_OK PAUSED',flush=True)


def tick(client, expected):
    result = client.invoke(FunctionName=STACK,InvocationType='RequestResponse',Payload=b'{"action":"tick"}')
    data = json.loads(result['Payload'].read())
    require(result['StatusCode']==200 and not result.get('FunctionError') and data==expected,
            'Unexpected sandbox tick '+str(data))


def send(sqs, row, batch):
    require(batch in ('B004','B005'),'Unexpected test message')
    obj = {'key':batch+'/manifest.json','version-id':row['batches'][batch]['manifest_version']}
    event = {'source':'aws.s3','detail-type':'Object Created','id':str(uuid4()),
             'account':r.ACCOUNT,'region':r.REGION,'detail':{'bucket':{'name':RAW},'object':obj}}
    return sqs.send_message(QueueUrl=URL,MessageBody=json.dumps(event))['MessageId']


def counts(sqs, visible):
    keys = access.a.pre.COUNTERS
    for _ in range(30):
        attrs = sqs.get_queue_attributes(QueueUrl=URL,AttributeNames=keys)['Attributes']
        if [int(attrs[k]) for k in keys]==[visible,0,0]:
            return
        time.sleep(3)
    raise RuntimeError('Check sandbox queue counts')


def check(db, row):
    def read(key):
        return db.get_item(Key={'pk':key},ConsistentRead=True).get('Item')
    require(read(r.SLOT) is None and read(r.KEY)==row,'Check sandbox ledger or lock')


def exercise(session, sid, db, sqs, client, row):
    check(db,None)
    counts(sqs,0)
    db.put_item(Item=row,ConditionExpression='attribute_not_exists(pk)')
    check(db,row)
    send(sqs,row,'B004')
    tick(client,{'state':'PAUSED'})
    counts(sqs,1)
    print('PAUSED_BEFORE_OK B004',flush=True)
    try:
        switch(session.client('cloudformation'),sid,'LIVE')
        require(deployed(session,'LIVE')==sid,'Wrong LIVE sandbox')
        tick(client,dict(state='ACKED',batch_id='B004',decision='REPLAY'))
        check(db,row)
        print('LIVE_ACK_OK B004 REPLAY',flush=True)
    finally:
        rollback(session,sid)
    counts(sqs,0)
    mid = send(sqs,row,'B005')
    tick(client,{'state':'PAUSED'})
    counts(sqs,1)
    # One diagnostic receive, immediately visible again. Never delete this message.
    messages = sqs.receive_message(QueueUrl=URL,MaxNumberOfMessages=1,WaitTimeSeconds=10,
        VisibilityTimeout=0,MessageSystemAttributeNames=['ApproximateReceiveCount']).get('Messages',[])
    require(len(messages)==1 and messages[0]['MessageId']==mid and
            messages[0]['Attributes']['ApproximateReceiveCount']=='1','Check retained test message')
    db.put_item(Item=dict(pk='PROBE#RESULT',stack_id=sid,ack='B004',retained='B005',message_id=mid),
                ConditionExpression='attribute_not_exists(pk)')
    print('PAUSED_AFTER_OK B005',mid,flush=True)


def run(action, session=None):
    require(action in ('plan','preview','probe','verify','rollback'),'Unknown command')
    if action=='rollback':
        require(session.region_name==r.REGION and session.client('sts').get_caller_identity()['Account']==r.ACCOUNT,
                'Wrong account or region')
        return rollback(session,session.client('cloudformation').describe_stacks(
            StackName=STACK)['Stacks'][0]['StackId'])
    plan()
    if action=='plan':
        return
    access.run('verify',session)
    row = access.a.snapshot(session)
    if action=='preview':
        print('ACTIVATION_PREVIEW_OK SANDBOX_ONLY')
        return
    sid = deployed(session,'PAUSED')
    db = session.resource('dynamodb').Table(STACK)
    sqs = session.client('sqs')
    if action=='probe':
        exercise(session,sid,db,sqs,session.client('lambda'),row)
    require(deployed(session,'PAUSED')==sid,'Unexpected stack')
    check(db,row)
    proof = db.get_item(Key={'pk':'PROBE#RESULT'},ConsistentRead=True).get('Item')
    require(proof and proof['stack_id']==sid and proof['ack']=='B004' and proof['retained']=='B005'
            and proof['message_id'],'Missing completed probe evidence')
    counts(sqs,1)
    require(access.a.snapshot(session)==row,'Main ledger changed')
    print('ACTIVATION_SANDBOX_OK',action,'PAUSED 1 test message retained')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','probe','verify','rollback'])
    mode = parser.parse_args().action
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=r.REGION)
    run(mode,aws)
