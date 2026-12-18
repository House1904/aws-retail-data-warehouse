"""Manual ticks, real DynamoDB/SQS and synthetic Step Functions evidence only."""
import argparse
import json
from pathlib import Path
import time
from uuid import uuid4

from infrastructure import ready_sandbox as ready, sqs_replay_probe
from infrastructure.dispatch_preflight import r, RAW, EXPECTED
from lambdas.dispatcher import execution_arn
from redshift.reconcile_b001 import require

STACK = 'ws-retail-finish-sandbox'
PATH = Path(__file__).with_suffix('.json')
PREFIX = f'arn:aws:states:{r.REGION}:{r.ACCOUNT}:stateMachine:'
CASES = ('B003','B004','B005')


def evidence(batch):
    ok = batch == 'B004'
    run = '00000000-0000-4000-8000-00000000'+batch.lower()
    zone = 'validated' if ok else 'quarantine'
    rows = 3 if ok else 7
    result = {k+'.$':'$.'+k for k in ('batch_id','sequence_no','bucket','key','version_id',
                                       'expected_sha256','owner','execution_name')}
    result.update(etl=dict(run=run),validation={
        'state':'VALIDATED','manifest_version.$':'$.version_id','manifest_sha256.$':'$.expected_sha256',
        'batch_id':batch,'source_rows':rows,'file_count':3 if ok else 5},
        quality=dict(batch_id=batch, state='VALIDATED' if ok else 'QUARANTINED',
                     run=run, rows=rows, file_count=3 if ok else 0,error_count=0 if ok else 5,
                     report_key=f'reports/{batch}/{run}.json',report_bucket=f'ws-retail-{zone}-{r.ACCOUNT}'))
    if ok:
        result.update(commitIntent='commit',stagePlan=dict(batch=batch,run=run,
                      sha=r.APPROVED[batch],intent='stage'))
        for field,phase,state in [('staging','stage','STAGE_VERIFIED'),('warehouse','commit','WAREHOUSE_CONFIRMED')]:
            sid = 'synthetic-'+phase
            result[phase+'Query'] = dict(id=sid)
            result[phase+'Result'] = dict(Status='FINISHED',Id=sid)
            result[field] = dict(batch=batch,run=run,state=state,statement_id=sid)
        result['warehouse']['intent']='commit'
    return result


ASL = dict(StartAt='Route',States={
    'Route':dict(Type='Choice',Choices=[dict(Variable='$.batch_id',StringEquals=b,Next=b)
                                        for b in CASES],Default='Unexpected'),
    'B003':dict(Type='Fail',Error='SandboxFailure'),
    'Unexpected':dict(Type='Fail',Error='UnexpectedBatch'),
    **{b:dict(Type='Pass',Parameters=evidence(b),End=True) for b in CASES[1:]}})


def template():
    doc = ready.template()
    res = doc['Resources']
    for key, field in [('Consumer','FunctionName'),('Ledger','TableName'),('Queue','QueueName')]:
        res[key]['Properties'][field] = STACK
    res['Logs']['Properties']['LogGroupName'] = '/aws/lambda/'+STACK
    res['Queue']['Properties']['VisibilityTimeout'] = 12
    res['Echo']['Properties']['DefinitionString'] = json.dumps(ASL)
    code = res['Consumer']['Properties']['Code']
    # Bind only this disposable copy to its own CloudFormation workflow.
    old = "ensure(workflow==f'arn:aws:states:ap-southeast-1:{account}:stateMachine:ws-retail-workflow')"
    new = ("ensure(workflow==os.environ['WORKFLOW_ARN'] and workflow.startswith("+repr(PREFIX)+")"
           " and workflow!="+repr(PREFIX+'ws-retail-workflow')+")")
    require(code['ZipFile'].count(old)==1,'Review workflow binding')
    code['ZipFile'] = code['ZipFile'].replace(old,new)
    compile(code['ZipFile'],'index.py','exec')
    grants = res['Role']['Properties']['Policies'][0]['PolicyDocument']['Statement']
    for grant in grants:
        if 'sqs:ReceiveMessage' in grant['Action']:
            grant['Action'] = ['sqs:ReceiveMessage','sqs:DeleteMessage']
        if 's3:GetObjectVersion' in grant['Action']:
            grant['Resource'] = [f'arn:aws:s3:::{RAW}/{b}/manifest.json' for b in CASES]
    grants.extend([
        dict(Effect='Allow',Action=['dynamodb:PutItem'],Resource={'Fn::GetAtt':['Ledger','Arn']},
             Condition={'ForAllValues:StringEquals':{'dynamodb:LeadingKeys':[r.KEY]}}),
        dict(Effect='Allow',Action=['states:DescribeExecution'],Resource={'Fn::Sub':
             'arn:aws:states:${AWS::Region}:${AWS::AccountId}:execution:${Echo.Name}:ws-B00*'})])
    return doc


def deployed(session):
    cf = session.client('cloudformation')
    stack = cf.describe_stacks(StackName=STACK)['Stacks'][0]
    require(stack['StackStatus']=='CREATE_COMPLETE','Check finish sandbox')
    sid = stack['StackId']
    raw = cf.get_template(StackName=sid,TemplateStage='Original')['TemplateBody']
    require((json.loads(raw) if isinstance(raw,str) else raw)==template(),'Unexpected template')
    ids = {i['LogicalResourceId']:i['PhysicalResourceId'] for i in
           cf.list_stack_resources(StackName=sid)['StackResourceSummaries']}
    url = f'https://sqs.{r.REGION}.amazonaws.com/{r.ACCOUNT}/{STACK}'
    arn = ids['Echo']
    require(ids['Queue']==url and ids['Ledger']==ids['Consumer']==STACK and
            arn.startswith(PREFIX) and arn!=PREFIX+'ws-retail-workflow','Wrong sandbox')
    wf = session.client('stepfunctions').describe_state_machine(stateMachineArn=arn)
    role = f'arn:aws:iam::{r.ACCOUNT}:role/'
    require(wf['type']=='STANDARD' and wf['status']=='ACTIVE' and
            wf['roleArn']==role+ids['EchoRole'] and json.loads(wf['definition'])==ASL,'Check mock ASL')
    cfg = session.client('lambda').get_function_configuration(FunctionName=STACK)
    require(cfg['State']=='Active' and cfg['Role']==role+ids['Role'] and
            cfg['Environment']['Variables']==dict(MODE='LIVE',QUEUE_URL=url,TABLE=STACK,
                ACCOUNT=r.ACCOUNT,RAW_BUCKET=RAW,WORKFLOW_ARN=arn),'Check sandbox wiring')
    return arn,url


def tick(client, wait_for_message=False):
    for _ in range(9):
        response = client.invoke(FunctionName=STACK,InvocationType='RequestResponse',
                                 Payload=b'{"action":"tick"}')
        reply = json.loads(response['Payload'].read())
        require(response['StatusCode']==200 and not response.get('FunctionError'),str(reply))
        if not wait_for_message or reply!={'state':'EMPTY'}:
            return reply
        time.sleep(1)
    raise RuntimeError('Sandbox message timeout')


def execution(sf, workflow, batch):
    arn = execution_arn(workflow,'ws-'+batch+'-'+r.APPROVED[batch])
    for _ in range(15):
        try:
            result = sf.describe_execution(executionArn=arn)
        except sf.exceptions.ExecutionDoesNotExist:
            time.sleep(1)
            continue
        if result['status']!='RUNNING':
            require(result['executionArn']==arn and result['stateMachineArn']==workflow,'Wrong execution')
            if batch=='B003':
                require(result['status']=='FAILED' and result.get('error')=='SandboxFailure','Expected failure')
            else:
                require(result['status']=='SUCCEEDED','Inspect execution '+arn)
            return result
        time.sleep(1)
    raise RuntimeError('Execution timeout')


def read(db,key):
    return db.get_item(Key={'pk':key},ConsistentRead=True).get('Item')


def initial(main, failed):
    row = ready.seed(main)
    if failed:
        del row['batches']['B003']
        row.update(rev=2,committed=2)
    return row


def expected(before,main,batch,result):
    from copy import deepcopy
    row = deepcopy(before)
    payload = json.loads(result['input'])
    owner = payload['owner']
    version = main['batches'][batch]['manifest_version']
    require(owner and payload==dict(batch_id=batch,sequence_no=int(batch[1:]),bucket=RAW,
            key=batch+'/manifest.json',version_id=version,owner=owner,
            expected_sha256=r.APPROVED[batch],execution_name='ws-'+batch+'-'+r.APPROVED[batch]),
            'Wrong workflow input')
    entry = dict(state='IN_PROGRESS',manifest_version=version,owner=owner,sha256=r.APPROVED[batch])
    row['batches'][batch] = entry
    row['rev'] += 1
    if batch!='B003':
        q = evidence(batch)['quality']
        entry.update(state='COMMITTED' if batch=='B004' else 'QUARANTINED',
                     execution_arn=result['executionArn'],run=q['run'],report_bucket=q['report_bucket'],
                     report_key=q['report_key'],error_count=q['error_count'])
        if batch=='B004':
            entry['statement_id']='synthetic-commit'
            row['committed'] += 1
        row['rev'] += 1
    return row


def run(session,action):
    require(action in ('preview','probe','failure','verify','verify-failure'),'Unknown action')
    main = sqs_replay_probe.snapshot(session)
    if action=='preview':
        print('FINISH_SANDBOX_PREVIEW_OK',STACK)
        return
    workflow,url = deployed(session)
    db = session.resource('dynamodb').Table(STACK)
    sf = session.client('stepfunctions')
    failed = action in ('failure','verify-failure')
    write = action in ('probe','failure')
    row = initial(main,failed)
    if write:
        require(read(db,r.KEY) is None and read(db,r.SLOT) is None and
                not sf.list_executions(stateMachineArn=workflow,maxResults=1)['executions'],
                'Fresh sandbox required, inspect before retry')
        db.put_item(Item=row,ConditionExpression='attribute_not_exists(pk)')
        client = session.client('lambda')
    for batch in (('B003',) if failed else ('B004','B005')):
        arn = execution_arn(workflow,'ws-'+batch+'-'+r.APPROVED[batch])
        if write:
            obj = {'key':batch+'/manifest.json','version-id':main['batches'][batch]['manifest_version']}
            event = {'source':'aws.s3','detail-type':'Object Created','id':str(uuid4()),
                     'account':r.ACCOUNT,'region':r.REGION,'detail':{'bucket':{'name':RAW},'object':obj}}
            session.client('sqs').send_message(QueueUrl=url,MessageBody=json.dumps(event))
            reply = tick(client,True)
            require(reply==dict(state='STARTED',execution=arn),str(reply))
            print('STARTED',batch,arn,flush=True)
        result = execution(sf,workflow,batch)
        row = expected(row,main,batch,result)
        if write:
            lock = read(db,r.SLOT)
            require(lock and lock['phase']=='STARTED' and lock['execution_arn']==arn,'Check claim')
            for _ in range(6):
                reply = tick(client)
                if reply.get('state')!='IN_PROGRESS':
                    break
                time.sleep(1)
            if failed:
                require(reply==dict(state='REVIEW',execution=arn,status='FAILED')
                        and read(db,r.SLOT)==lock,'Failure lock changed')
            else:
                require(reply==dict(state='FINALIZED',batch_id=batch,result=row['batches'][batch]['state'],
                        revision=row['rev'],committed=row['committed']),str(reply))
                require(read(db,r.SLOT) is None and read(db,r.KEY)==row,'Check finalization')
                print('FINALIZED',batch,row['batches'][batch]['state'],flush=True)
                ack = tick(client,True)
                require(ack==dict(state='ACKED',batch_id=batch,decision=EXPECTED[batch]),str(ack))
                require(read(db,r.SLOT) is None and read(db,r.KEY)==row,'ACK changed ledger')
                print('REDELIVERY_ACK_OK',batch)
    slot = read(db,r.SLOT)
    if failed:
        require(slot and slot['execution_arn']==arn and slot['phase']=='STARTED'
                and slot['owner']==row['batches']['B003']['owner'] and slot['payload_json']==result['input'],
                'Expected retained lock')
    else:
        require(slot is None,'Unexpected lock')
    require(read(db,r.KEY)==row and sqs_replay_probe.snapshot(session)==main,'Check ledgers')
    print('FAILURE_LOCK_OK' if failed else 'FINISH_LEDGER_OK rev=7 committed=4')
    print('FINISH_SANDBOX_OK',action)


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['build','plan','preview','probe','verify','failure','verify-failure'])
    action = parser.parse_args().action
    data = (json.dumps(template(),indent=2)+'\n').encode()
    if action=='build':
        PATH.write_bytes(data)
    ready.check_template(PATH.read_bytes(),data)
    print('FINISH_SANDBOX_PLAN_OK 7 resources')
    if action not in ('build','plan'):
        import boto3
        run(boto3.Session(region_name=r.REGION),action)
