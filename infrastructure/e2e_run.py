"""One isolated B005 dispatch. Only start seeds and sends. Never resubmit on resume."""
import argparse
import json
import time
from uuid import UUID
from infrastructure import activation_gate as gate, e2e_dispatch as d, e2e_etl as etl
from infrastructure.duplicate_tick import payload
from redshift.reconcile_b001 import REGION, require

q = d.q
MODES = ('plan','preview','start','status','finish','verify')


def evidence(main,wf,result,bucket):
    arn = q.execution_arn(wf,q.NAME)
    require(result['status']=='SUCCEEDED' and result['executionArn']==arn and
            result['stateMachineArn']==wf and result['name']==q.NAME,'Check B005 execution')
    event = json.loads(result['input'])
    owner = event['owner']
    require(owner and event==dict(batch_id='B005',sequence_no=5,bucket=q.RAW,key='B005/manifest.json',
            version_id=q.VERSION,expected_sha256=q.etl.SHA,owner=owner,execution_name=q.NAME),
            'Wrong B005 execution input')
    out = json.loads(result['output'])
    token = out['etl']['run']
    require(str(UUID(token))==token and UUID(token).version==4 and token!=q.RUN,'Wrong UUID')
    quality = dict(state='QUARANTINED',batch_id='B005',run=token,rows=7,file_count=0,error_count=5,
                   report_bucket=bucket,report_key=f'quarantine/reports/B005/{token}.json')
    v,job = out['validation'],out['glue']
    require(isinstance(job,dict) and job and job.get('JobName',d.JOB)==d.JOB and
            out==dict(event,validation=v,etl=dict(run=token),quality=quality,glue=job) and
            v['state']=='VALIDATED' and v['manifest_version']==q.VERSION and v['manifest_sha256']==q.etl.SHA
            and v['batch_id']=='B005' and v['source_rows']==7 and v['file_count']==5,'Wrong B005 output')
    row = q.seed(main)
    row['rev'] = 6
    row['batches']['B005'] = dict(owner=owner,manifest_version=q.VERSION,sha256=q.etl.SHA,
        execution_arn=arn,**{k:quality[k] for k in ('run','state','error_count','report_bucket','report_key')})
    return row,token,job


def inventory(s3,glue,bucket,token,job):
    page = glue.get_job_runs(JobName=d.JOB,MaxResults=10)
    jobs = page['JobRuns']
    require(not page.get('NextToken') and len(jobs)==3 and len({j['Id'] for j in jobs})==3,
            'Expected three distinct Glue runs')
    keys = {etl.storage.key()}
    args = []
    for b in ('B004','B005'):
        key = etl.receipt(b)
        keys.add(key)
        saved = json.loads(etl.read(s3,bucket,key))
        old = saved['--RUN_TOKEN']
        require(str(UUID(old))==old and saved==etl.arguments(b,old),'Invalid original receipt')
        args.append(saved)
    args.append(etl.arguments('B005',token))
    require(len({a['--RUN_TOKEN'] for a in args})==3,'Reused run token')
    for a in args:
        hits = [j for j in jobs if all(j['Arguments'].get(k)==v for k,v in a.items())]
        require(len(hits)==1 and hits[0]['JobRunState']=='SUCCEEDED','Missing successful Glue run')
        keys.update(etl.outputs(s3,bucket,a['--BATCH_ID'],a['--RUN_TOKEN']))
    jid = hits[0]['Id']
    require(all(job[k]==jid for k in ('Id','JobRunId','JobRunID') if k in job),'Wrong Glue ID')
    page = s3.list_objects_v2(Bucket=bucket,ExpectedBucketOwner=d.ACCOUNT)
    actual = {x['Key'] for x in page.get('Contents',[]) if not x['Key'].startswith('temp/')}
    require(not page.get('IsTruncated') and actual==keys and len(keys)==9,'Unexpected scratch inventory')
    print('E2E_INVENTORY_OK 3 jobs 9 objects',jid,token)


def send(db,sqs,main):
    seed = q.seed(main)
    body = payload(main,'B005')
    db.put_item(Item=seed,ConditionExpression='attribute_not_exists(pk)')
    print('SANDBOX_SEEDED do not repeat start',flush=True)
    mid = sqs.send_message(QueueUrl=d.URL,MessageBody=body)['MessageId']
    print('SANDBOX_SENT',mid,flush=True)


def tick(client,attempts=1):
    for _ in range(attempts):
        resp = client.invoke(FunctionName=d.STACK,InvocationType='RequestResponse',Payload=b'{"action":"tick"}')
        reply = json.loads(resp['Payload'].read())
        require(resp['StatusCode']==200 and not resp.get('FunctionError'),str(reply))
        if reply.get('state')!='EMPTY':
            return reply
        time.sleep(1)
    raise RuntimeError('No message observed. Inspect status and queue. Never repeat start.')


def counters(session):
    keys = q.access.a.pre.COUNTERS
    a = session.client('sqs').get_queue_attributes(QueueUrl=d.URL,AttributeNames=keys)['Attributes']
    return {k:int(a[k]) for k in keys}


def process(mode,session,db,main,bucket,wf,client):
    sf = session.client('stepfunctions')
    arn = q.execution_arn(wf,q.NAME)
    row,slot = q.base.read(db,q.r.KEY),q.base.read(db,q.r.SLOT)
    page = sf.list_executions(stateMachineArn=wf,maxResults=2)
    items = page['executions']
    if mode=='status':
        print('SANDBOX_REV',(row or {}).get('rev'),'LOCK',(slot or {}).get('phase'),counters(session))
        for x in items:
            r = sf.describe_execution(executionArn=x['executionArn'])
            print('EXECUTION',x['executionArn'],r['status'],r.get('error',''))
        return
    require(not page.get('nextToken') and [x['executionArn'] for x in items] in ([],[arn]),
            'Unexpected sandbox execution history')
    seed = q.seed(main)
    if mode=='finish' and row==seed and slot is None and not items:
        reply = tick(client,5)
        require(reply==dict(state='STARTED',execution=arn),str(reply))
        print('E2E_STARTED',arn,'Check status then finish')
        return
    if slot:
        entry = row['batches']['B005']
        seed['batches']['B005'] = dict(state='IN_PROGRESS',owner=slot['owner'],
                                       sha256=q.etl.SHA,manifest_version=q.VERSION)
        seed['rev'] = 5
        require(row==seed and slot['workflow_arn']==wf and slot['execution_name']==q.NAME
                and slot['owner'],'Unexpected claim')
        if mode=='finish' and slot['phase']=='STARTING':
            reply = tick(client)
            require(reply=={'state':'CHECK_PENDING'} or
                    (reply['state'] in ('RECOVERED','STARTED') and reply['execution']==arn),str(reply))
            print('E2E_RECOVERY',reply,'Check status then finish')
            return
        require(slot['phase']=='STARTED' and slot['execution_arn']==arn,'Unexpected lock')
    require(items,'Wait for execution history or inspect status')
    result = sf.describe_execution(executionArn=arn)
    require(result['status']=='SUCCEEDED','Execution '+result['status']+'. Inspect status. Do not restart.')
    expected,token,job = evidence(main,wf,result,bucket)
    inventory(session.client('s3'),session.client('glue'),bucket,token,job)
    if mode=='finish' and slot:
        require(slot['payload_json']==result['input'] and entry['owner']==expected['batches']['B005']['owner'],
                'Claim does not match execution')
        reply = tick(client)
        require(reply==dict(state='FINALIZED',batch_id='B005',result='QUARANTINED',revision=6,committed=4),
                str(reply))
        print('B005_FINALIZED QUARANTINED',flush=True)
    def closed():
        require(q.base.read(db,q.r.KEY)==expected and q.base.read(db,q.r.SLOT) is None,
                'Check final ledger and lock')
    closed()
    if mode=='finish':
        reply = tick(client,20)
        require(reply==dict(state='ACKED',batch_id='B005',decision='QUARANTINED'),str(reply))
        print('B005_REDELIVERY_ACK_OK',flush=True)
    for _ in range(30):
        if not any(counters(session).values()):
            break
        time.sleep(3)
    else:
        raise RuntimeError('Inspect sandbox queue counters')
    closed()
    print('E2E_RUN_'+mode.upper()+'_OK B005 QUARANTINED rev=6 committed=4 errors=5')


def run(mode,session=None):
    require(mode in MODES,'Unsupported action')
    d.run('plan')
    print('E2E_RUN_PLAN_OK B005 SANDBOX_ONLY NO_SCHEDULE NO_SQL')
    if mode=='plan':
        return
    if mode in ('preview','start'):
        d.run('verify',session)
        etl.sources(session.client('s3'),'B005')
    elif mode!='status':
        gate.audit(session)
    bucket = etl.storage.target(session,etl.storage.template())
    wf = d.deployed(session,bucket)
    db = session.resource('dynamodb').Table(d.STACK)
    if mode=='status':
        return process(mode,session,db,None,bucket,wf,None)
    main = q.access.a.snapshot(session)
    q.seed(main)
    etl.storage.artifact(session.client('s3'),bucket,False)
    client = None
    if mode in ('start','finish'):
        from botocore.config import Config
        cfg = Config(retries={'total_max_attempts':1})
        client = session.client('lambda',config=cfg)
    if mode=='preview':
        print('E2E_RUN_PREVIEW_OK NO_SEND NO_INVOKE')
    elif mode=='start':
        require(d.fresh(session,bucket)==wf,'Deployment changed')
        send(db,session.client('sqs',config=cfg),main)
        reply = tick(client,5)
        require(reply==dict(state='STARTED',execution=q.execution_arn(wf,q.NAME)),str(reply))
        print('E2E_STARTED',reply['execution'],flush=True)
    else:
        process(mode,session,db,main,bucket,wf,client)
    require(q.access.a.snapshot(session)==main,'Main ledger changed')
    print('MAIN_UNCHANGED PAUSED DISABLED')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('mode',choices=MODES)
    mode = parser.parse_args().mode
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(mode,aws)
