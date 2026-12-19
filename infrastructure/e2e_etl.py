"""Two operator-started Glue runs. No scheduler, main ledger writes or SQL."""
import argparse
from hashlib import sha256
import json
from uuid import UUID, uuid4
from infrastructure import e2e_storage as storage
from infrastructure.manifest_backfill import PINNED
from infrastructure.quarantine_sandbox import VERSION
from lambdas.validator import fetch
from redshift import etl_b004, etl_b005
from redshift.reconcile_b001 import ACCOUNT, REGION, APPROVED, require

JOB = storage.JOB
VERSIONS = {'B004':PINNED['B004'],'B005':VERSION}
COUNTS = {'B004':etl_b004.COUNTS,'B005':etl_b005.COUNTS}


def sources(s3,batch):
    for name in ('B001',batch):
        data,version = fetch(s3,storage.RAW,name+'/manifest.json',32768)
        expected = PINNED['B001'] if name=='B001' else VERSIONS[name]
        require(version==expected and sha256(data).hexdigest()==APPROVED[name], 'Manifest drift '+name)
        files = json.loads(data)['files']
        for f in files:
            blob,_ = fetch(s3,storage.RAW,f['key'],f['bytes'])
            require(len(blob)==f['bytes'] and sha256(blob).hexdigest()==f['sha256'],'Changed '+f['key'])
    require({x['key']:x['rows'] for x in files}==
            {batch+'/'+t+'.csv':n for t,n in COUNTS[batch].items()},'Wrong input rows')
    print('E2E_SOURCE_OK',batch,len(files),'files',sum(COUNTS[batch].values()),'rows')


def read(s3,bucket,key):
    obj = s3.get_object(Bucket=bucket,Key=key,ExpectedBucketOwner=ACCOUNT)
    with obj['Body'] as stream:
        blob = stream.read(65537)
    require(0<len(blob)==obj['ContentLength']<=65536,'Invalid size '+key)
    return blob


def receipt(batch):
    return 'control/12d2/'+batch+'.json'


def arguments(batch,token):
    return {'--BATCH_ID':batch,'--MANIFEST_VERSION':VERSIONS[batch],'--RUN_TOKEN':token}


def outputs(s3,bucket,batch,token):
    ok = batch=='B004'
    zone = 'validated' if ok else 'quarantine'
    path = f'{zone}/reports/{batch}/{token}.json'
    data = json.loads(read(s3,bucket,path))
    files = data['files']
    require(data==dict(batch_id=batch,run=token,manifest_version=VERSIONS[batch],
            sha256=APPROVED[batch],state='VALIDATED' if ok else 'QUARANTINED',
            errors=[] if ok else etl_b005.ERRORS,rows=3 if ok else 7,files=files),
            'Report mismatch '+batch)
    require(isinstance(files,list) and len(files)==(3 if ok else 0),'Wrong output count')
    keys = {path}
    for f in files:
        name = f['table']
        key = f'tables/{name}/batch_partition=B004/run={token}/part-00000.parquet'
        require(name in COUNTS['B004'] and f['key']==key and f['rows']==1,'Wrong output file')
        dest = 'validated/'+key
        blob = read(s3,bucket,dest)
        require(blob.startswith(b'PAR1') and blob.endswith(b'PAR1') and len(blob)==f['bytes']
                and sha256(blob).hexdigest()==f['sha256'],'Parquet mismatch '+name)
        keys.add(dest)
    require(len(keys)==1+len(files),'Duplicate table')
    print('E2E_REPORT_OK',batch,data['state'],token,data['rows'],'rows',len(files),'files',
          len(data['errors']),'errors')
    return keys


def inspect(s3,glue,bucket,batches):
    page = s3.list_objects_v2(Bucket=bucket,ExpectedBucketOwner=ACCOUNT)
    require(not page.get('IsTruncated'),'Review large bucket inventory')
    actual = {i['Key'] for i in page.get('Contents',[]) if not i['Key'].startswith('temp/')}
    expected = {storage.key()}
    runs = glue.get_job_runs(JobName=JOB,MaxResults=10)
    require(not runs.get('NextToken'),'Review unexpected job history')
    jobs = runs['JobRuns']
    require(len(jobs)==len(batches),'Unexpected run count. Inspect job history before retrying.')
    for b in batches:
        marker = receipt(b)
        saved = json.loads(read(s3,bucket,marker))
        token = saved['--RUN_TOKEN']
        require(str(UUID(token))==token,'Invalid token')
        args = arguments(b,token)
        require(saved==args,'Receipt mismatch')
        hits = [j for j in jobs if all(j.get('Arguments',{}).get(k)==v for k,v in args.items())]
        require(len(hits)==1,'Expected one matching Glue run '+b)
        job = hits[0]
        print('E2E_JOB',b,job['Id'],job['JobRunState'])
        if job['JobRunState'] in ('STARTING','RUNNING','WAITING','STOPPING'):
            return False
        require(job['JobRunState']=='SUCCEEDED',job.get('ErrorMessage') or 'Inspect failed Glue run')
        expected.add(marker)
        expected.update(outputs(s3,bucket,b,token))
    require(actual==expected,'Unexpected scratch objects. Review before continuing.')
    return True


def launch(s3,glue,bucket,batch):
    require(bucket.startswith(storage.STACK+'-scratch-'),'Unexpected target')
    args = arguments(batch,str(uuid4()))
    s3.put_object(Bucket=bucket,Key=receipt(batch),Body=json.dumps(args).encode(),
                  IfNoneMatch='*',ExpectedBucketOwner=ACCOUNT,ContentType='application/json')
    print('E2E_RESERVED',batch,args['--RUN_TOKEN'],flush=True)
    result = glue.start_job_run(JobName=JOB,Arguments=args)
    print('E2E_STARTED',batch,result['JobRunId'],flush=True)


def run(mode,batch,session=None):
    require(mode in ('plan','preview','start','status','verify') and batch in VERSIONS,'Invalid arguments')
    storage.run('plan')
    print('E2E_ETL_PLAN_OK',batch,'ISOLATED NO_SQL')
    if mode=='plan':
        return
    storage.gate.audit(session)
    bucket = storage.target(session,storage.template())
    s3 = session.client('s3')
    storage.artifact(s3,bucket,False)
    glue = session.client('glue')
    job = glue.get_job(JobName=JOB)['Job']
    require((job['GlueVersion'],job['WorkerType'],job['NumberOfWorkers'],job['Timeout'],
             job['MaxRetries'],job['ExecutionProperty']['MaxConcurrentRuns'])==
            ('5.0','G.1X',2,10,0,1),'Review Glue limits')
    pending = mode in ('preview','start')
    batches = ['B004'] if batch=='B005' else []
    if not pending:
        batches.append(batch)
    if not inspect(s3,glue,bucket,batches):
        require(mode=='status','Wait for the current job')
        return
    if pending:
        sources(s3,batch)
        if mode=='start':
            from botocore.config import Config
            launch(s3,session.client('glue',config=Config(retries={'total_max_attempts':1})),bucket,batch)
            return
    print('E2E_ETL_'+mode.upper()+'_OK',batch,'NO_JOB_STARTED')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('mode',choices=['plan','preview','start','status','verify'])
    parser.add_argument('--batch',required=True,choices=list(VERSIONS))
    args = parser.parse_args()
    aws = None
    if args.mode!='plan':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(args.mode,args.batch,aws)
