"""B005 integration using real Validator and Reader with the original quarantine report."""
import argparse
import json
import time
from copy import deepcopy
from pathlib import Path
from uuid import uuid4
from infrastructure import dispatcher_access as access, finish_sandbox as base
from infrastructure.dispatch_preflight import RAW, r
from lambdas.dispatcher import execution_arn
from redshift import etl_b005 as etl
from redshift.reconcile_b001 import require

STACK = 'ws-retail-quarantine-sandbox'
PATH = Path(__file__).with_suffix('.json')
RUN = '47662e05-1270-44b6-9a7d-7d12d39d4a0e'
VERSION = '5sOhD8Cuf9fjBKjMBVqQyb8eF4a8DPNj'
NAME = 'ws-B005-'+etl.SHA
URL = f'https://sqs.{r.REGION}.amazonaws.com/{r.ACCOUNT}/{STACK}'
FN = f'arn:aws:lambda:{r.REGION}:{r.ACCOUNT}:function:'
TASKS = {'ValidateManifest':FN+'ws-retail-validator','ReadQualityReport':FN+'ws-retail-quality-report'}


def definition():
    src = access.a.workflow.build.generate()['Resources']['Workflow']['Properties']
    states = json.loads(src['DefinitionString'])['States']
    graph = {k:states[k] for k in (*TASKS,'CheckResult','Rejected','ValidatorError','ReportError','Quarantined')}
    for key, arn in TASKS.items():
        graph[key]['Resource'] = arn
    graph['OnlyB005'] = dict(Type='Choice', Choices=[{'And':[
        dict(Variable='$.'+key,StringEquals=value) for key,value in
        [('batch_id','B005'),('version_id',VERSION),('expected_sha256',etl.SHA),
         ('bucket',RAW),('key','B005/manifest.json'),('execution_name',NAME)]],
        'Next':'ValidateManifest'}],Default='WrongInput')
    graph['WrongInput'] = dict(Type='Fail',Error='SandboxInputMismatch')
    graph['PrepareRun'] = dict(Type='Pass',Result=dict(run=RUN),ResultPath='$.etl',Next='ReadQualityReport')
    graph['CheckDataQuality'] = dict(Type='Choice',Choices=[dict(Variable='$.quality.state',
        StringEquals='QUARANTINED',Next='Quarantined')],Default='ReportError')
    return dict(StartAt='OnlyB005',TimeoutSeconds=240,States=graph)


def template():
    doc = base.template()
    res = doc['Resources']
    for key,field in [('Consumer','FunctionName'),('Queue','QueueName'),('Ledger','TableName')]:
        res[key]['Properties'][field] = STACK
    res['Logs']['Properties']['LogGroupName'] = '/aws/lambda/'+STACK
    res['Queue']['Properties'].update(VisibilityTimeout=35,MessageRetentionPeriod=3600)
    res['Echo']['Properties']['DefinitionString'] = json.dumps(definition())
    res['EchoRole']['Properties']['Policies'] = [dict(PolicyName='ReadEvidence',
        PolicyDocument=dict(Version='2012-10-17',Statement=[dict(Effect='Allow',
            Action='lambda:InvokeFunction',Resource=list(TASKS.values()))]))]
    lock, state = access.grants()[:2]
    for stmt in (lock,state):
        stmt['Resource'] = {'Fn::GetAtt':['Ledger','Arn']}
    grants = res['Role']['Properties']['Policies'][0]['PolicyDocument']['Statement']
    grants[:] = [s for s in grants if not any(x in s['Action'] for x in
                 ('dynamodb:PutItem','dynamodb:UpdateItem','dynamodb:DeleteItem'))]+[lock,state]
    for s in grants:
        if 's3:GetObjectVersion' in s['Action']:
            s['Resource'] = f'arn:aws:s3:::{RAW}/B005/manifest.json'
        if 'states:DescribeExecution' in s['Action']:
            s['Resource'] = {'Fn::Sub':'arn:aws:states:${AWS::Region}:${AWS::AccountId}:execution:${Echo.Name}:'+NAME}
    return doc


def deployed(session):
    cf = session.client('cloudformation')
    access.a.template(cf, STACK, template())
    ids = {i['LogicalResourceId']:i['PhysicalResourceId'] for i in
           cf.list_stack_resources(StackName=STACK)['StackResourceSummaries']}
    arn = ids['Echo']
    require(ids['Queue']==URL and ids['Ledger']==ids['Consumer']==STACK and
            arn.startswith(base.PREFIX+'Echo-') and arn!=access.a.workflow.ARN, 'Check sandbox identities')
    cfg = session.client('lambda').get_function_configuration(FunctionName=STACK)
    require(cfg['State']=='Active' and cfg['Role']==access.a.ROLE+ids['Role'] and
            cfg['Environment']['Variables']==dict(MODE='LIVE',ACCOUNT=r.ACCOUNT,TABLE=STACK,
            QUEUE_URL=URL,WORKFLOW_ARN=arn,RAW_BUCKET=RAW), 'Check sandbox Lambda')
    wf = session.client('stepfunctions').describe_state_machine(stateMachineArn=arn)
    require(wf['type']=='STANDARD' and wf['status']=='ACTIVE' and wf['roleArn']==access.a.ROLE+ids['EchoRole']
            and json.loads(wf['definition'])==definition(), 'Check sandbox workflow')
    return arn


def seed(main):
    row = deepcopy(main)
    entry = row['batches'].pop('B005')
    require(entry['manifest_version']==VERSION and entry['run']==RUN and
            entry['state']=='QUARANTINED' and entry['error_count']==5 and entry['sha256']==etl.SHA
            and row['rev']==5 and row['committed']==4, 'Unexpected B005 baseline')
    row['rev'] = 4
    return row


def expected(main, wf, result):
    row = seed(main)
    event = json.loads(result['input'])
    owner = event['owner']
    arn = execution_arn(wf, NAME)
    require(owner and event==dict(batch_id='B005',sequence_no=5,bucket=RAW,key='B005/manifest.json',
            version_id=VERSION,expected_sha256=etl.SHA,owner=owner,execution_name=NAME)
            and result['executionArn']==arn and result['stateMachineArn']==wf and result['status']=='SUCCEEDED',
            'Unexpected execution')
    out = json.loads(result['output'])
    q = dict(state='QUARANTINED',batch_id='B005',run=RUN,rows=7,file_count=0,error_count=5,
             report_bucket=etl.QUARANTINE,report_key=f'reports/B005/{RUN}.json')
    v = out['validation']
    require(out==dict(event,validation=v,etl=dict(run=RUN),quality=q) and
            v['state']=='VALIDATED' and v['manifest_version']==VERSION and v['manifest_sha256']==etl.SHA
            and v['batch_id']=='B005' and v['source_rows']==7 and v['file_count']==5, 'Wrong B005 evidence')
    row['rev'] = 6
    row['batches']['B005'] = dict(owner=owner,manifest_version=VERSION,sha256=etl.SHA,
        execution_arn=arn,**{k:q[k] for k in ('run','state','error_count','report_bucket','report_key')})
    return row


def tick(client):
    resp = client.invoke(FunctionName=STACK,InvocationType='RequestResponse',Payload=b'{"action":"tick"}')
    reply = json.loads(resp['Payload'].read())
    require(resp['StatusCode']==200 and not resp.get('FunctionError'),str(reply))
    return reply


def run(session,action):
    require(action in ('preview','probe','verify'),'Unknown action')
    access.run('verify',session)
    main = access.a.snapshot(session)
    row = seed(main)
    etl.check_outputs(session.client('s3'),f'reports/B005/{RUN}.json')
    sf = session.client('stepfunctions')
    check = sf.validate_state_machine_definition(definition=json.dumps(definition()),type='STANDARD')
    require(check['result']=='OK',str(check.get('diagnostics')))
    if action=='preview':
        print('QUARANTINE_SANDBOX_PREVIEW_OK B005 EXISTING_REPORT')
        return
    wf = deployed(session)
    arn = execution_arn(wf,NAME)
    db = session.resource('dynamodb').Table(STACK)
    sqs = session.client('sqs')
    def empty():
        keys = access.a.pre.COUNTERS
        attrs = sqs.get_queue_attributes(QueueUrl=URL,AttributeNames=keys)['Attributes']
        return all(attrs[k]=='0' for k in keys)
    def executions():
        return sf.list_executions(stateMachineArn=wf,maxResults=2)['executions']
    if action=='probe':
        require(empty() and not executions() and base.read(db,r.KEY) is None and base.read(db,r.SLOT) is None,
                'Fresh sandbox required. Inspect before retry')
        db.put_item(Item=row,ConditionExpression='attribute_not_exists(pk)')
        event = {'source':'aws.s3','detail-type':'Object Created','id':str(uuid4()),
                 'account':r.ACCOUNT,'region':r.REGION,'detail':{'bucket':{'name':RAW},
                 'object':{'key':'B005/manifest.json','version-id':VERSION}}}
        sqs.send_message(QueueUrl=URL,MessageBody=json.dumps(event))
        client = session.client('lambda')
        for _ in range(5):
            reply = tick(client)
            if reply.get('state')!='EMPTY':
                break
        require(reply==dict(state='STARTED',execution=arn),str(reply))
        print('B005_STARTED',arn,flush=True)
        for _ in range(90):
            time.sleep(3)
            reply = tick(client)
            if reply.get('state')!='IN_PROGRESS':
                break
        require(reply==dict(state='FINALIZED',batch_id='B005',result='QUARANTINED',revision=6,committed=4),
                str(reply))
        print('B005_FINALIZED QUARANTINED',flush=True)
        for _ in range(20):
            reply = tick(client)
            if reply.get('state')!='EMPTY':
                break
            time.sleep(1)
        require(reply==dict(state='ACKED',batch_id='B005',decision='QUARANTINED'),str(reply))
        print('B005_REDELIVERY_ACK_OK')
    result = sf.describe_execution(executionArn=arn)
    require(base.read(db,r.KEY)==expected(main,wf,result) and base.read(db,r.SLOT) is None,
            'Unexpected sandbox ledger or lock')
    for _ in range(30):
        if empty() and [x['executionArn'] for x in executions()]==[arn]:
            break
        time.sleep(3)
    else:
        raise RuntimeError('Check sandbox queue and execution count')
    require(access.a.snapshot(session)==main,'Main ledger changed')
    print('QUARANTINE_SANDBOX_OK',action,'rev=6 committed=4 errors=5')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','probe','verify'])
    action = parser.parse_args().action
    data = (json.dumps(template(),indent=2)+'\n').encode()
    base.ready.check_template(PATH.read_bytes(),data)
    print('QUARANTINE_SANDBOX_PLAN_OK 7 resources NO_GLUE NO_REDSHIFT')
    if action!='plan':
        import boto3
        run(boto3.Session(region_name=r.REGION),action)
