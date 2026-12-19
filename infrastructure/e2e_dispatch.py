"""Build and inspect an isolated B005 dispatcher. No invocations or job submissions."""
import argparse
import json
from pathlib import Path
from infrastructure import quarantine_sandbox as q, e2e_warehouse as wh
from redshift.reconcile_b001 import ACCOUNT, REGION, require

STACK = 'ws-retail-e2e-dispatch'
READER = STACK+'-reader'
PATH = Path(__file__).with_suffix('.json')
URL = f'https://sqs.{REGION}.amazonaws.com/{ACCOUNT}/{STACK}'
JOB = wh.etl.JOB
ARN = f'arn:aws:glue:{REGION}:{ACCOUNT}:job/{JOB}'


def reader():
    constants = dict(ACCOUNT=ACCOUNT,VERSION=q.VERSION,SHA=q.etl.SHA,ERRORS=q.etl.ERRORS)
    src = (PATH.parents[1]/'lambdas/e2e_reader.py').read_text(encoding='utf8')
    code = ''.join(k+' = '+repr(v)+'\n' for k,v in constants.items())+src
    compile(code,'index.py','exec')
    return code


def definition():
    d = q.definition()
    d['TimeoutSeconds'] = 1200
    states = d['States']
    states['OnlyB005']['Choices'][0]['And'].append(
        dict(Variable='$$.Execution.Name',StringEquals=q.NAME))
    src = q.access.a.workflow.build.generate()['Resources']['Workflow']['Properties']
    original = json.loads(src['DefinitionString'])['States']
    for name in ('PrepareRun','RunGlueJob','ETLError'):
        states[name] = original[name]
    states['RunGlueJob']['Parameters']['JobName'] = JOB
    states['ReadQualityReport']['Resource'] = q.FN+READER
    return d


def template():
    doc = q.template()
    doc['Parameters'] = dict(ScratchBucket=dict(Type='String',AllowedPattern=wh.PATTERNS['ScratchBucket']))
    r = doc['Resources']
    scratch = {'Ref':'ScratchBucket'}
    for k,field in [('Consumer','FunctionName'),('Ledger','TableName'),('Queue','QueueName')]:
        r[k]['Properties'][field] = STACK
    r['Logs']['Properties']['LogGroupName'] = '/aws/lambda/'+STACK
    consumer = r['Consumer']['Properties']
    consumer['Environment']['Variables']['SCRATCH'] = scratch
    code = consumer['Code']['ZipFile']
    for old,new in [
        ("quality['report_key']==f'reports/{batch}/{run}.json'",
         "quality['report_key']==f'quarantine/reports/{batch}/{run}.json'"),
        ("ensure(quality['report_bucket']==f'ws-retail-{zone}-{account}')",
         "ensure(rejected and quality['report_bucket']==os.environ['SCRATCH'])")]:
        require(code.count(old)==1,'Review sandbox report binding')
        code = code.replace(old,new)
    compile(code,'index.py','exec')
    consumer['Code']['ZipFile'] = code
    r['ReaderLogs'] = dict(Type='AWS::Logs::LogGroup',Properties=dict(
        LogGroupName='/aws/lambda/'+READER,RetentionInDays=1))
    def arn(name):
        return {'Fn::GetAtt':[name,'Arn']}
    def allow(actions,resource):
        return dict(Effect='Allow',Action=actions,Resource=resource)
    role = r['Role']['Properties']
    read = allow('s3:GetObject',{'Fn::Sub':'arn:aws:s3:::${ScratchBucket}/quarantine/reports/B005/*.json'})
    logs = allow(['logs:CreateLogStream','logs:PutLogEvents'],arn('ReaderLogs'))
    r['ReaderRole'] = dict(Type='AWS::IAM::Role',Properties=dict(
        AssumeRolePolicyDocument=role['AssumeRolePolicyDocument'],
        Policies=[dict(PolicyName='ReadB005',PolicyDocument=dict(Version='2012-10-17',Statement=[read,logs]))]))
    r['Reader'] = dict(Type='AWS::Lambda::Function',Properties=dict(FunctionName=READER,
        Runtime='python3.13',Handler='index.handler',Role=arn('ReaderRole'),Timeout=30,
        Environment=dict(Variables=dict(SCRATCH=scratch)),Code=dict(ZipFile=reader())))
    grants = r['EchoRole']['Properties']['Policies'][0]['PolicyDocument']
    grants['Statement'] = [allow('lambda:InvokeFunction',[q.TASKS['ValidateManifest'],arn('Reader')]),
        allow(['glue:StartJobRun','glue:GetJobRun','glue:GetJobRuns','glue:BatchStopJobRun'],ARN)]
    r['Echo']['Properties']['DefinitionString'] = json.dumps(definition(),separators=(',',':'))
    return doc


def deployed(session,bucket):
    cf = session.client('cloudformation')
    q.access.a.template(cf,STACK,template())
    params = cf.describe_stacks(StackName=STACK)['Stacks'][0]['Parameters']
    require({p['ParameterKey']:p['ParameterValue'] for p in params}=={'ScratchBucket':bucket},'Wrong bucket')
    ids = {x['LogicalResourceId']:x['PhysicalResourceId'] for x in
           cf.list_stack_resources(StackName=STACK)['StackResourceSummaries']}
    wf = ids['Echo']
    require(set(ids)==set(template()['Resources']) and ids['Consumer']==ids['Ledger']==STACK
            and ids['Queue']==URL and ids['Reader']==READER and wf.startswith(q.base.PREFIX+'Echo-'),
            'Wrong stack resources')
    sf = session.client('stepfunctions')
    machine = sf.describe_state_machine(stateMachineArn=wf)
    require(machine['type']=='STANDARD' and machine['status']=='ACTIVE' and
            machine['roleArn']==q.access.a.ROLE+ids['EchoRole'] and
            json.loads(machine['definition'])==definition(),'Unexpected state machine')
    env = dict(SCRATCH=bucket,ACCOUNT=ACCOUNT,TABLE=STACK,MODE='LIVE',
               RAW_BUCKET=q.RAW,QUEUE_URL=URL,WORKFLOW_ARN=wf)
    for fn,role,variables in [(STACK,'Role',env),(READER,'ReaderRole',dict(SCRATCH=bucket))]:
        cfg = session.client('lambda').get_function_configuration(FunctionName=fn)
        require(cfg['State']=='Active' and cfg['LastUpdateStatus']=='Successful' and
                cfg['Role']==q.access.a.ROLE+ids[role] and cfg['Environment']['Variables']==variables,
                'Check Lambda '+fn)
    return wf


def fresh(session,bucket):
    wf = deployed(session,bucket)
    require(not session.client('stepfunctions').list_executions(
        stateMachineArn=wf,maxResults=1)['executions'],'Inspect existing executions')
    page = session.client('dynamodb').scan(TableName=STACK,ConsistentRead=True,Limit=1,Select='COUNT')
    require(page['Count']==0 and not page.get('LastEvaluatedKey'),'Sandbox ledger not empty')
    keys = q.access.a.pre.COUNTERS
    attrs = session.client('sqs').get_queue_attributes(QueueUrl=URL,AttributeNames=keys)['Attributes']
    require(all(attrs[k]=='0' for k in keys),'Sandbox queue not empty')
    return wf


def run(action,session=None):
    require(action in ('plan','preview','verify'),'Unsupported mode')
    doc = template()
    require(len(PATH.read_bytes())<=51200 and json.loads(PATH.read_text(encoding='utf8'))==doc,
            'Review e2e_dispatch.json')
    print('E2E_DISPATCH_PLAN_OK 10 resources B005 NO_SCHEDULE NO_REDSHIFT')
    if action=='plan':
        return
    values = wh.bindings(session)
    wh.access(session,values,True)
    bucket = values['ScratchBucket']
    result = session.client('stepfunctions').validate_state_machine_definition(
        definition=json.dumps(definition()),type='STANDARD')
    require(result['result']=='OK',str(result.get('diagnostics')))
    if action=='verify':
        print('EMPTY_SANDBOX_OK',fresh(session,bucket))
    print('SCRATCH_BUCKET',bucket)
    print('E2E_DISPATCH_'+action.upper()+'_OK NO_SEND NO_JOB_RUN')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','verify'])
    action = parser.parse_args().action
    aws = None
    if action!='plan':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(action,aws)
