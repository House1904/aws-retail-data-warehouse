"""Isolated STARTING recovery with the unchanged dispatcher and a Standard Pass."""
import argparse
import json
import time
from pathlib import Path
from uuid import uuid4

from infrastructure import ready_sandbox as ready, sqs_replay_probe
from infrastructure.dispatch_preflight import r, RAW
from lambdas.dispatch_claim import prepare
from lambdas.dispatcher import execution_arn
from lambdas.validator import fetch
from redshift.reconcile_b001 import require

STACK = 'ws-retail-recovery-sandbox'
PATH = Path(__file__).with_suffix('.json')
PREFIX = f'arn:aws:states:{r.REGION}:{r.ACCOUNT}:stateMachine:'
RESULT = 'PROBE#RECOVERY'


def template():
    doc = ready.template()
    res = doc['Resources']
    del res['Queue']
    res['Ledger']['Properties']['TableName'] = STACK
    res['Logs']['Properties']['LogGroupName'] = '/aws/lambda/'+STACK
    fn = res['Consumer']['Properties']
    fn['FunctionName'] = STACK
    del fn['Environment']['Variables']['QUEUE_URL']
    policy = res['Role']['Properties']['Policies'][0]['PolicyDocument']
    policy['Statement'] = [
        dict(Effect='Allow', Action=['logs:CreateLogStream','logs:PutLogEvents'],
             Resource={'Fn::GetAtt':['Logs','Arn']}),
        dict(Effect='Allow', Action=['dynamodb:GetItem'],Resource={'Fn::GetAtt':['Ledger','Arn']}),
        dict(Effect='Allow', Action=['dynamodb:PutItem','dynamodb:UpdateItem'],
             Resource={'Fn::GetAtt':['Ledger','Arn']},
             Condition={'ForAllValues:StringEquals':{'dynamodb:LeadingKeys':[r.SLOT]}}),
        dict(Effect='Allow', Action=['states:StartExecution'],Resource={'Ref':'Echo'}),
        dict(Effect='Allow', Action=['states:DescribeExecution'],Resource={'Fn::Sub':
             'arn:aws:states:${AWS::Region}:${AWS::AccountId}:execution:${Echo.Name}:'+ready.NAME})]
    return doc


def deployed(session):
    cf = session.client('cloudformation')
    stack = cf.describe_stacks(StackName=STACK)['Stacks'][0]
    require(stack['StackStatus']=='CREATE_COMPLETE','Check recovery stack')
    sid = stack['StackId']
    raw = cf.get_template(StackName=sid,TemplateStage='Original')['TemplateBody']
    require((json.loads(raw) if isinstance(raw,str) else raw)==template(),'Unexpected recovery template')
    ids = {i['LogicalResourceId']:i['PhysicalResourceId'] for i in
           cf.list_stack_resources(StackName=sid)['StackResourceSummaries']}
    arn = ids['Echo']
    require(ids['Ledger']==ids['Consumer']==STACK and arn.startswith(PREFIX)
            and arn!=PREFIX+'ws-retail-workflow','Wrong sandbox')
    role = f'arn:aws:iam::{r.ACCOUNT}:role/'
    wf = session.client('stepfunctions').describe_state_machine(stateMachineArn=arn)
    require(wf['type']=='STANDARD' and wf['status']=='ACTIVE' and
            wf['roleArn']==role+ids['EchoRole'] and json.loads(wf['definition'])==ready.ASL,
            'Expected task-free workflow')
    cfg = session.client('lambda').get_function_configuration(FunctionName=STACK)
    require(cfg['State']=='Active' and cfg['Role']==role+ids['Role'] and
            cfg['Environment']['Variables']==dict(MODE='LIVE',TABLE=STACK,
                ACCOUNT=r.ACCOUNT,RAW_BUCKET=RAW,WORKFLOW_ARN=arn),'Check Lambda')
    return arn


def fixture(main, workflow, blob, owner, now):
    row = ready.seed(main)
    version = main['batches']['B004']['manifest_version']
    route, plan = prepare(row,r.SLOT,r.APPROVED,'B004',version,blob,RAW,owner)
    require(route=='READY' and plan['name']==ready.NAME,'Unexpected route')
    row['batches']['B004'] = plan['entry']
    row['rev'] += 1
    slot = dict(pk=r.SLOT,owner=owner,phase='STARTING',since=now-120,
                workflow_arn=workflow,execution_name=plan['name'],payload_json=plan['payload'])
    return row,slot


def tick(client):
    res = client.invoke(FunctionName=STACK,InvocationType='RequestResponse',Payload=b'{"action":"tick"}')
    reply = json.loads(res['Payload'].read())
    require(res['StatusCode']==200 and not res.get('FunctionError'),str(reply))
    return reply


def finished(sf,arn):
    for _ in range(15):
        try:
            result = sf.describe_execution(executionArn=arn)
        except sf.exceptions.ExecutionDoesNotExist:
            time.sleep(1)
            continue
        if result['status']!='RUNNING':
            require(result['status']=='SUCCEEDED','Inspect sandbox execution')
            return result
        time.sleep(1)
    raise RuntimeError('Execution timeout. Inspect sandbox before retry.')


def single(sf,workflow,arn):
    for _ in range(10):
        page = sf.list_executions(stateMachineArn=workflow,maxResults=2)
        if page['executions']:
            require([e['executionArn'] for e in page['executions']]==[arn]
                    and not page.get('nextToken'),'Unexpected execution history')
            return
        time.sleep(1)
    raise RuntimeError('Execution not listed yet')


def restore(db,old,arn):
    # Reproduce the lost-confirmation window only in this disposable table.
    db.update_item(Key={'pk':r.SLOT},
        UpdateExpression='SET #p=:starting REMOVE #a',
        ConditionExpression=('#p=:started AND #a=:arn AND #o=:owner AND #w=:wf '
                             'AND #j=:body AND #n=:name AND #t=:since'),
        ExpressionAttributeNames={'#p':'phase','#a':'execution_arn','#o':'owner',
            '#w':'workflow_arn','#j':'payload_json','#n':'execution_name','#t':'since'},
        ExpressionAttributeValues={':starting':'STARTING',':started':'STARTED',':arn':arn,
            ':owner':old['owner'],':wf':old['workflow_arn'],':body':old['payload_json'],
            ':name':old['execution_name'],':since':old['since']})


def run(session,action):
    require(action in ('preview','probe','verify'),'Invalid action')
    main = sqs_replay_probe.snapshot(session)
    if action=='preview':
        print('RECOVERY_SANDBOX_PREVIEW_OK',STACK)
        return
    workflow = deployed(session)
    arn = execution_arn(workflow,ready.NAME)
    sf = session.client('stepfunctions')
    db = session.resource('dynamodb').Table(STACK)

    def read(key):
        return db.get_item(Key={'pk':key},ConsistentRead=True).get('Item')

    def insert(item):
        db.put_item(Item=item,ConditionExpression='attribute_not_exists(pk)')

    if action=='probe':
        require(all(read(k) is None for k in (r.KEY,r.SLOT,RESULT)) and
                not sf.list_executions(stateMachineArn=workflow,maxResults=1)['executions'],
                'Fresh sandbox required. Inspect before retry.')
        version = main['batches']['B004']['manifest_version']
        blob,_ = fetch(session.client('s3'),RAW,'B004/manifest.json',32768,version)
        ledger,slot = fixture(main,workflow,blob,uuid4().hex,int(time.time()))
        insert(ledger)
        insert(slot)
        client = session.client('lambda')
        reply = tick(client)
        require(reply==dict(state='STARTED',execution=arn),str(reply))
        result = finished(sf,arn)
        started = dict(slot,phase='STARTED',execution_arn=arn)
        require(read(r.KEY)==ledger and read(r.SLOT)==started,'Unexpected first handoff')
        ready.check(main,ledger,started,workflow,result)
        print('MISSING_EXECUTION_STARTED_OK',arn,flush=True)
        restore(db,slot,arn)
        require(read(r.KEY)==ledger and read(r.SLOT)==slot,'Unexpected restored state')
        reply = tick(client)
        require(reply==dict(state='RECOVERED',execution=arn,status='SUCCEEDED'),str(reply))
        require(read(r.KEY)==ledger and read(r.SLOT)==started,'Recovery changed claim')
        single(sf,workflow,arn)
        print('EXISTING_EXECUTION_RECOVERED_OK',arn)
        insert(dict(pk=RESULT,execution_arn=arn,owner=slot['owner'],first='STARTED',second='RECOVERED'))
    marker = read(RESULT)
    slot = read(r.SLOT)
    require(slot and marker==dict(pk=RESULT,execution_arn=arn,owner=slot['owner'],
                                  first='STARTED',second='RECOVERED'),'Incomplete probe. Inspect logs.')
    ready.check(main,read(r.KEY),slot,workflow,finished(sf,arn))
    single(sf,workflow,arn)
    require(sqs_replay_probe.snapshot(session)==main,'Main ledger changed')
    print('ONE_EXECUTION_OK B004 IN_PROGRESS rev=4 committed=3')
    print('RECOVERY_SANDBOX_OK',action)


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['build','plan','preview','probe','verify'])
    action = parser.parse_args().action
    data = (json.dumps(template(),indent=2)+'\n').encode()
    if action=='build':
        PATH.write_bytes(data)
    ready.check_template(PATH.read_bytes(),data)
    print('RECOVERY_SANDBOX_PLAN_OK 6 resources')
    if action not in ('build','plan'):
        import boto3
        run(boto3.Session(region_name=r.REGION),action)
