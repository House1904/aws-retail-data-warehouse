"""Disposable Lambda integration test. No scheduler, workflow start or main queue access."""
import argparse
import json
import time
from pathlib import Path
from uuid import uuid4
from infrastructure import dispatcher_finish, sqs_replay_probe
from infrastructure.dispatch_preflight import RAW, EXPECTED, r
from redshift.reconcile_b001 import require

STACK = 'ws-retail-dispatch-sandbox'
PATH = Path(__file__).with_name('dispatcher_sandbox.json')
BATCHES = ('B004', 'B005')


def template():
    def arn(name):
        return {'Fn::GetAtt': [name, 'Arn']}

    def resource(kind, **props):
        return {'Type': 'AWS::'+kind, 'Properties': props}

    def allow(actions, target, **kw):
        return dict(Effect='Allow', Action=actions, Resource=target, **kw)

    code = dispatcher_finish.local()['Resources']['Dispatcher']['Properties']['Code']
    logs = resource('Logs::LogGroup', LogGroupName='/aws/lambda/'+STACK, RetentionInDays=1)
    queue = resource('SQS::Queue', QueueName=STACK, SqsManagedSseEnabled=True, VisibilityTimeout=40,
                     MessageRetentionPeriod=600)
    table = resource('DynamoDB::Table', TableName=STACK, BillingMode='PAY_PER_REQUEST',
                     AttributeDefinitions=[dict(AttributeName='pk', AttributeType='S')],
                     KeySchema=[dict(AttributeName='pk', KeyType='HASH')])
    grants = [
        allow(['logs:CreateLogStream','logs:PutLogEvents'], arn('Logs')),
        allow(['sqs:ReceiveMessage','sqs:DeleteMessage'], arn('Queue')),
        allow(['dynamodb:GetItem'], arn('Ledger')),
        allow(['dynamodb:PutItem','dynamodb:DeleteItem'], arn('Ledger'),
              Condition={'ForAllValues:StringEquals':{'dynamodb:LeadingKeys':[r.SLOT]}}),
        allow(['s3:GetObjectVersion'], [f'arn:aws:s3:::{RAW}/{b}/manifest.json' for b in BATCHES])]
    role = resource('IAM::Role', AssumeRolePolicyDocument=dict(Version='2012-10-17',
        Statement=[dict(Effect='Allow', Principal={'Service':'lambda.amazonaws.com'},
                        Action='sts:AssumeRole')]), Policies=[dict(PolicyName='SandboxOnly',
        PolicyDocument=dict(Version='2012-10-17', Statement=grants))])
    env = dict(MODE='LIVE', ACCOUNT=r.ACCOUNT, TABLE={'Ref':'Ledger'}, QUEUE_URL={'Ref':'Queue'},
               RAW_BUCKET=RAW, WORKFLOW_ARN='disabled-for-terminal-replay')
    function = resource('Lambda::Function', FunctionName=STACK, Handler='index.handler',
        Runtime='python3.13', Timeout=30, MemorySize=256, Role=arn('Role'),
        Code=code, Environment={'Variables':env})
    return dict(AWSTemplateFormatVersion='2010-09-09',
                Resources=dict(Logs=logs, Queue=queue, Ledger=table, Role=role, Consumer=function))


def deployed(session):
    cf = session.client('cloudformation')
    stack = cf.describe_stacks(StackName=STACK)['Stacks'][0]
    require(stack['StackStatus']=='CREATE_COMPLETE', 'Check sandbox stack')
    sid = stack['StackId']
    raw = cf.get_template(StackName=sid, TemplateStage='Original')['TemplateBody']
    require((json.loads(raw) if isinstance(raw,str) else raw)==template(), 'Sandbox template drift')
    resources = {i['LogicalResourceId']:i['PhysicalResourceId'] for i in
                 cf.list_stack_resources(StackName=sid)['StackResourceSummaries']}
    name, url = resources['Ledger'], resources['Queue']
    require(name==STACK and
            url==f'https://sqs.{r.REGION}.amazonaws.com/{r.ACCOUNT}/{STACK}'
            and resources['Consumer']==STACK, 'Unexpected sandbox resources')
    cfg = session.client('lambda').get_function_configuration(FunctionName=STACK)
    expected = dict(template()['Resources']['Consumer']['Properties']['Environment']['Variables'],
                    TABLE=name, QUEUE_URL=url)
    require(cfg['State']=='Active' and cfg['Environment']['Variables']==expected
            and cfg['Role']==f"arn:aws:iam::{r.ACCOUNT}:role/{resources['Role']}", 'Check sandbox Lambda')
    return name, url


def tick(client):
    result = client.invoke(FunctionName=STACK, InvocationType='RequestResponse',
                           Payload=b'{"action":"tick"}')
    data = json.loads(result['Payload'].read())
    require(result['StatusCode']==200 and not result.get('FunctionError'), str(data))
    return data


def exercise(sqs, client, url, row, batch):
    version = row['batches'][batch]['manifest_version']
    event = {'source':'aws.s3', 'detail-type':'Object Created', 'account':r.ACCOUNT,
             'region':r.REGION, 'id':str(uuid4()), 'detail':{'bucket':{'name':RAW},
             'object':{'key':batch+'/manifest.json', 'version-id':version}}}
    sqs.send_message(QueueUrl=url, MessageBody=json.dumps(event))
    for _ in range(3):
        response = tick(client)
        if response != {'state':'EMPTY'}:
            break
        time.sleep(1)
    require(response==dict(state='ACKED', batch_id=batch, decision=EXPECTED[batch]),
            'Unexpected tick '+str(response))
    print('LAMBDA_ACK_OK', batch, EXPECTED[batch])


def probe(session, row):
    name, url = deployed(session)
    db = session.resource('dynamodb').Table(name)
    sqs, client = session.client('sqs'), session.client('lambda')
    def read(key):
        return db.get_item(Key={'pk':key}, ConsistentRead=True).get('Item')
    def verify():
        require(read(r.SLOT) is None and read(r.KEY)==row, 'Review sandbox lock or ledger')
    require(read(r.SLOT) is None, 'Sandbox busy')
    if read(r.KEY) is None:
        db.put_item(Item=row, ConditionExpression='attribute_not_exists(pk)')
    verify()
    require(tick(client)=={'state':'EMPTY'}, 'Expected empty sandbox')
    for batch in BATCHES:
        exercise(sqs, client, url, row, batch)
        verify()
    require(tick(client)=={'state':'EMPTY'}, 'Check sandbox queue')
    verify()
    require(sqs_replay_probe.snapshot(session)==row, 'Main ledger changed')
    print('DISPATCH_SANDBOX_OK')


def run(session, action):
    row = sqs_replay_probe.snapshot(session)
    if action=='preview':
        print('DISPATCH_SANDBOX_PREVIEW_OK', STACK)
    elif action=='probe':
        probe(session, row)
    else:
        raise ValueError(action)


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['build','plan','preview','probe'])
    action = parser.parse_args().action
    encoded = (json.dumps(template(), indent=2)+'\n').encode()
    if action=='build':
        PATH.write_bytes(encoded)
    require(len(encoded)<=51200 and PATH.read_bytes()==encoded, 'Check sandbox template')
    print('DISPATCH_SANDBOX_PLAN_OK 5 resources')
    if action in ('preview','probe'):
        import boto3
        run(boto3.Session(region_name=r.REGION), action)
