"""Read-only controls for one scheduled, empty sandbox tick."""
import argparse
import json
from pathlib import Path
from infrastructure import activation_gate as gate, activation_sandbox as box
from redshift.reconcile_b001 import REGION, ACCOUNT, require

STACK = 'ws-retail-scheduler-sandbox'
GROUP = f'arn:aws:scheduler:{REGION}:{ACCOUNT}:schedule-group/{STACK}'
ARN = f'arn:aws:scheduler:{REGION}:{ACCOUNT}:schedule/{STACK}/{STACK}'
FN = f'arn:aws:lambda:{REGION}:{ACCOUNT}:function:{STACK}'
URL = f'https://sqs.{REGION}.amazonaws.com/{ACCOUNT}/{STACK}'
KEY = 'PROBE#SCHEDULER#12E'
PATH = Path(__file__).with_suffix('.json')
INPUT = dict(action='tick',schedule='<aws.scheduler.schedule-arn>',
             scheduled='<aws.scheduler.scheduled-time>',execution='<aws.scheduler.execution-id>')
WRAPPER = '''
dispatch_handler = handler

def handler(event, context):
    import boto3
    if (set(event) != {'action','schedule','scheduled','execution'} or
        event['action'] != 'tick' or event['schedule'] != EXPECTED_ARN or
        not event['execution'] or event['execution'].startswith('<') or
        event['scheduled'] != os.environ['WHEN']+'Z'):
        raise ValueError('Unexpected scheduled input')
    response = dispatch_handler({'action':'tick'},context)
    if response != {'state':'EMPTY'}:
        raise ValueError('Expected an empty sandbox queue')
    table = boto3.resource('dynamodb').Table(os.environ['TABLE'])
    table.put_item(Item=dict(event,pk=RECEIPT,request=context.aws_request_id,state='EMPTY'),
                   ConditionExpression='attribute_not_exists(pk)')
    return response
'''


def template():
    doc = box.template()
    doc['Parameters'] = dict(
        When=dict(Type='String',Default='2099-01-01T00:00:00',
                  AllowedPattern='[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:00'),
        ScheduleState=dict(Type='String',Default='DISABLED',AllowedValues=['DISABLED','ENABLED']))
    r = doc['Resources']
    for name,field in [('Consumer','FunctionName'),('Ledger','TableName'),('Queue','QueueName')]:
        r[name]['Properties'][field] = STACK
    r['Logs']['Properties']['LogGroupName'] = '/aws/lambda/'+STACK
    fn = r['Consumer']['Properties']
    fn['Environment']['Variables'].update(MODE='LIVE',WHEN={'Ref':'When'})
    fn['Code']['ZipFile'] += f'\nEXPECTED_ARN = {ARN!r}\nRECEIPT = {KEY!r}\n'+WRAPPER
    compile(fn['Code']['ZipFile'],'index.py','exec')
    def arn(name):
        return {'Fn::GetAtt':[name,'Arn']}
    def grant(actions,name,keys=None):
        item = dict(Effect='Allow',Action=actions,Resource=arn(name))
        if keys:
            item['Condition']={'ForAllValues:StringEquals':{'dynamodb:LeadingKeys':keys}}
        return item
    policy = r['Role']['Properties']['Policies'][0]['PolicyDocument']
    policy['Statement'] = [
        grant(['logs:CreateLogStream','logs:PutLogEvents'],'Logs'),
        grant('sqs:ReceiveMessage','Queue'),
        grant(['dynamodb:PutItem','dynamodb:DeleteItem'],'Ledger',['LOCK#PIPELINE']),
        grant('dynamodb:PutItem','Ledger',[KEY])]
    r['Group'] = dict(Type='AWS::Scheduler::ScheduleGroup',Properties=dict(Name=STACK))
    trust = dict(Effect='Allow',Principal=dict(Service='scheduler.amazonaws.com'),
                 Action='sts:AssumeRole',Condition={'StringEquals':{'aws:SourceAccount':ACCOUNT},
                 'ArnEquals':{'aws:SourceArn':GROUP}})
    r['ScheduleRole'] = dict(Type='AWS::IAM::Role',Properties=dict(
        AssumeRolePolicyDocument=dict(Version='2012-10-17',Statement=[trust]),
        Policies=[dict(PolicyName='InvokeSandbox',PolicyDocument=dict(Version='2012-10-17',
                  Statement=[grant('lambda:InvokeFunction','Consumer')]))]))
    r['Schedule'] = dict(Type='AWS::Scheduler::Schedule',Properties=dict(
        Name=STACK,GroupName={'Ref':'Group'},State={'Ref':'ScheduleState'},
        ScheduleExpression={'Fn::Sub':'at(${When})'},ScheduleExpressionTimezone='UTC',
        FlexibleTimeWindow=dict(Mode='OFF'),Target=dict(Arn=arn('Consumer'),RoleArn=arn('ScheduleRole'),
        Input=json.dumps(INPUT),RetryPolicy=dict(MaximumRetryAttempts=0,MaximumEventAgeInSeconds=60))))
    return doc


def check_schedule(schedule,role,when,state):
    t = schedule['Target']
    require(schedule['Arn']==ARN and schedule['State']==state and
            schedule['ScheduleExpression']=='at('+when+')' and
            schedule['ScheduleExpressionTimezone']=='UTC' and schedule['FlexibleTimeWindow']=={'Mode':'OFF'}
            and t['Arn']==FN and t['RoleArn']==role and json.loads(t['Input'])==INPUT and
            t['RetryPolicy']==dict(MaximumRetryAttempts=0,MaximumEventAgeInSeconds=60),
            'Unexpected sandbox schedule')


def receipt(rows,when):
    require(len(rows)==1,'Expected one receipt and no lock')
    row = rows[0]
    require(row['execution'] and not row['execution'].startswith('<') and row['request'] and
            row==dict(pk=KEY,state='EMPTY',action='tick',schedule=ARN,scheduled=when+'Z',
                      request=row['request'],execution=row['execution']),'Wrong tick evidence')
    print('SCHEDULED_EMPTY_OK',row['scheduled'],row['execution'],row['request'])


def inspect(session,mode):
    cf = session.client('cloudformation')
    a = gate.access.a
    a.template(cf,STACK,template())
    params = cf.describe_stacks(StackName=STACK)['Stacks'][0]['Parameters']
    p = {i['ParameterKey']:i['ParameterValue'] for i in params}
    state,when = p['ScheduleState'],p['When']
    target = session.client('scheduler').get_schedule(Name=STACK,GroupName=STACK)
    check_schedule(target,a.role(cf,STACK,'ScheduleRole'),when,state)
    cfg = session.client('lambda').get_function_configuration(FunctionName=STACK)
    expected = dict(MODE='LIVE',WHEN=when,QUEUE_URL=URL,TABLE=STACK,ACCOUNT=ACCOUNT,
                    RAW_BUCKET=box.RAW,WORKFLOW_ARN='disabled-for-terminal-replay')
    require(cfg['FunctionArn']==FN and cfg['State']=='Active' and cfg['LastUpdateStatus']=='Successful'
            and cfg['Role']==a.role(cf,STACK,'Role') and cfg['Environment']['Variables']==expected,
            'Check sandbox Lambda')
    keys = a.pre.COUNTERS
    counts = session.client('sqs').get_queue_attributes(QueueUrl=URL,AttributeNames=keys)['Attributes']
    require(all(counts[k]=='0' for k in keys),'Sandbox queue not empty')
    page = session.resource('dynamodb').Table(STACK).scan(ConsistentRead=True,Limit=2)
    rows = page['Items']
    print('SCHEDULE_SANDBOX',state,when+'Z',[row['pk'] for row in rows])
    require(not page.get('LastEvaluatedKey'),'Review extra sandbox records')
    if mode=='ready':
        require(state=='DISABLED' and not rows,'Expected unused disabled sandbox')
    if mode=='verify':
        receipt(rows,when)


def run(mode,session=None):
    require(mode in ('plan','preview','ready','status','verify'),'Unknown action')
    require(len(PATH.read_bytes())<=51200 and json.loads(PATH.read_text(encoding='utf8'))==template(),
            'Review scheduler_sandbox.json')
    print('SCHEDULER_PLAN_OK 8 resources ONE_TIME DEFAULT_DISABLED')
    if mode=='plan':
        return
    gate.audit(session)
    if mode!='preview':
        inspect(session,mode)
    gate.access.a.snapshot(session)
    print('SCHEDULER_'+mode.upper()+'_OK READ_ONLY MAIN_PAUSED DISABLED')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('mode',choices=['plan','preview','ready','status','verify'])
    mode = parser.parse_args().mode
    session = None
    if mode!='plan':
        import boto3
        session = boto3.Session(region_name=REGION)
    run(mode,session)
