"""Single B004 handoff to an isolated, task-free Standard workflow."""
import argparse
from copy import deepcopy
import json
from pathlib import Path
import time
from uuid import uuid4

from infrastructure import dispatcher_sandbox as base, sqs_replay_probe
from infrastructure.dispatch_preflight import r, RAW
from lambdas.dispatcher import execution_arn
from redshift.reconcile_b001 import require

STACK = 'ws-retail-ready-sandbox'
PATH = Path(__file__).with_name('ready_sandbox.json')
ASL = dict(StartAt='Echo', States={'Echo':dict(Type='Pass', End=True)})
BATCH = 'B004'
NAME = 'ws-'+BATCH+'-'+r.APPROVED[BATCH]


def template():
    doc = base.template()
    resources = doc['Resources']
    for key, field in [('Consumer','FunctionName'),('Ledger','TableName'),('Queue','QueueName')]:
        resources[key]['Properties'][field] = STACK
    resources['Logs']['Properties']['LogGroupName'] = '/aws/lambda/'+STACK
    resources['EchoRole'] = dict(Type='AWS::IAM::Role',Properties=dict(
        AssumeRolePolicyDocument=dict(Version='2012-10-17',Statement=[dict(
            Effect='Allow',Principal={'Service':'states.amazonaws.com'},Action='sts:AssumeRole',
            Condition={'StringEquals':{'aws:SourceAccount':r.ACCOUNT}})])))
    resources['Echo'] = dict(Type='AWS::StepFunctions::StateMachine',Properties=dict(
        StateMachineType='STANDARD', RoleArn={'Fn::GetAtt':['EchoRole','Arn']},
        DefinitionString=json.dumps(ASL)))
    env = resources['Consumer']['Properties']['Environment']['Variables']
    env['WORKFLOW_ARN'] = {'Ref':'Echo'}
    grants = resources['Role']['Properties']['Policies'][0]['PolicyDocument']['Statement']
    for grant in grants:
        if 'sqs:ReceiveMessage' in grant['Action']:
            grant['Action'] = ['sqs:ReceiveMessage']
        if 's3:GetObjectVersion' in grant['Action']:
            grant['Resource'] = [f'arn:aws:s3:::{RAW}/{BATCH}/manifest.json']
    grants.extend([
        dict(Effect='Allow',Action=['dynamodb:UpdateItem'],Resource={'Fn::GetAtt':['Ledger','Arn']},
             Condition={'ForAllValues:StringEquals':{'dynamodb:LeadingKeys':[r.KEY,r.SLOT]}}),
        dict(Effect='Allow',Action=['states:StartExecution'],Resource={'Ref':'Echo'})])
    return doc


def deployed(session):
    cf = session.client('cloudformation')
    stack = cf.describe_stacks(StackName=STACK)['Stacks'][0]
    require(stack['StackStatus']=='CREATE_COMPLETE', 'Check ready sandbox stack')
    sid = stack['StackId']
    raw = cf.get_template(StackName=sid,TemplateStage='Original')['TemplateBody']
    require((json.loads(raw) if isinstance(raw,str) else raw)==template(), 'Unexpected template')
    ids = {i['LogicalResourceId']:i['PhysicalResourceId'] for i in
           cf.list_stack_resources(StackName=sid)['StackResourceSummaries']}
    url = f'https://sqs.{r.REGION}.amazonaws.com/{r.ACCOUNT}/{STACK}'
    arn = ids['Echo']
    prefix = f'arn:aws:states:{r.REGION}:{r.ACCOUNT}:stateMachine:'
    require(ids['Queue']==url and ids['Ledger']==ids['Consumer']==STACK and
            arn.startswith(prefix) and arn!=prefix+'ws-retail-workflow', 'Wrong sandbox')
    wf = session.client('stepfunctions').describe_state_machine(stateMachineArn=arn)
    role = f'arn:aws:iam::{r.ACCOUNT}:role/'
    require(wf['type']=='STANDARD' and wf['status']=='ACTIVE' and
            wf['roleArn']==role+ids['EchoRole'] and json.loads(wf['definition'])==ASL,
            'Expected task-free echo workflow')
    cfg = session.client('lambda').get_function_configuration(FunctionName=STACK)
    require(cfg['State']=='Active' and cfg['Role']==role+ids['Role'] and
            cfg['Environment']['Variables']==dict(MODE='LIVE',QUEUE_URL=url,TABLE=STACK,
                ACCOUNT=r.ACCOUNT,RAW_BUCKET=RAW,WORKFLOW_ARN=arn), 'Check Lambda wiring')
    return arn,url


def seed(row):
    return dict(pk=r.KEY, rev=3, committed=3,
                batches={b:deepcopy(row['batches'][b]) for b in ('B001','B002','B003')})


def check(row, ledger, slot, workflow, result):
    arn = execution_arn(workflow, NAME)
    owner = slot['owner']
    require(isinstance(owner,str) and owner and slot['pk']==r.SLOT and slot['phase']=='STARTED'
            and slot['workflow_arn']==workflow and slot['execution_name']==NAME
            and slot['execution_arn']==arn, 'Wrong lock or execution')
    version = row['batches'][BATCH]['manifest_version']
    expected = seed(row)
    expected['rev'] += 1
    expected['batches'][BATCH] = dict(state='IN_PROGRESS',sha256=r.APPROVED[BATCH],
                                      owner=owner,manifest_version=version)
    require(ledger==expected, 'Unexpected sandbox claim')
    event = dict(batch_id=BATCH, sequence_no=4, owner=owner, execution_name=NAME,
                 key=BATCH+'/manifest.json', bucket=RAW, version_id=version,
                 expected_sha256=r.APPROVED[BATCH])
    require(result['status']=='SUCCEEDED' and result['executionArn']==arn and
            result['stateMachineArn']==workflow and result['name']==NAME and
            result['input']==slot['payload_json']==json.dumps(event,sort_keys=True,separators=(',',':'))
            and json.loads(result['output'])==event, 'Echo evidence mismatch')


def run(session, action):
    require(action in ('preview','probe','verify'), 'Invalid action')
    row = sqs_replay_probe.snapshot(session)
    if action=='preview':
        print('READY_SANDBOX_PREVIEW_OK', STACK)
        return
    workflow,url = deployed(session)
    arn = execution_arn(workflow,NAME)
    db = session.resource('dynamodb').Table(STACK)
    sf = session.client('stepfunctions')

    def read(key):
        return db.get_item(Key={'pk':key},ConsistentRead=True).get('Item')

    if action=='probe':
        require(read(r.KEY) is None and read(r.SLOT) is None and
                not sf.list_executions(stateMachineArn=workflow,maxResults=1)['executions'],
                'Use verify or inspect existing sandbox')
        db.put_item(Item=seed(row),ConditionExpression='attribute_not_exists(pk)')
        obj = {'key':BATCH+'/manifest.json','version-id':row['batches'][BATCH]['manifest_version']}
        event = {'source':'aws.s3','detail-type':'Object Created','id':str(uuid4()),
                 'account':r.ACCOUNT,'region':r.REGION,'detail':{'bucket':{'name':RAW},'object':obj}}
        session.client('sqs').send_message(QueueUrl=url,MessageBody=json.dumps(event))
        for _ in range(3):
            response = session.client('lambda').invoke(FunctionName=STACK,
                InvocationType='RequestResponse',Payload=b'{"action":"tick"}')
            reply = json.loads(response['Payload'].read())
            require(response['StatusCode']==200 and not response.get('FunctionError'),str(reply))
            if reply!={'state':'EMPTY'}:
                break
            time.sleep(1)
        require(reply==dict(state='STARTED',execution=arn), 'Unexpected tick '+str(reply))
        print('READY_STARTED',arn)
    slot = read(r.SLOT)
    require(slot and slot.get('execution_arn')==arn,'Check sandbox handoff')
    for _ in range(12):
        try:
            result = sf.describe_execution(executionArn=arn)
        except sf.exceptions.ExecutionDoesNotExist:
            time.sleep(1)
            continue
        if result['status']!='RUNNING':
            break
        time.sleep(1)
    else:
        raise RuntimeError('Wait and run verify only')
    check(row,read(r.KEY),slot,workflow,result)
    require(sqs_replay_probe.snapshot(session)==row,'Main ledger changed')
    print('B004_CLAIM_OK IN_PROGRESS rev=4 committed=3')
    print('ECHO_HANDOFF_OK SUCCEEDED')
    print('READY_SANDBOX_OK')


def check_template(actual, expected):
    # Git can check out JSON with CRLF on Windows. Keep all other bytes strict.
    require(max(len(actual), len(expected)) <= 51200, 'Ready sandbox template exceeds 51200 bytes')
    require(actual.replace(b'\r\n', b'\n') == expected, 'Rebuild ready sandbox template')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['build','plan','preview','probe','verify'])
    action = parser.parse_args().action
    data = (json.dumps(template(),indent=2)+'\n').encode()
    if action=='build':
        PATH.write_bytes(data)
    check_template(PATH.read_bytes(), data)
    print('READY_SANDBOX_PLAN_OK 7 resources')
    if action in ('preview','probe','verify'):
        import boto3
        run(boto3.Session(region_name=r.REGION),action)
