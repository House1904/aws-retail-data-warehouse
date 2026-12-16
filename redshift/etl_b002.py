"""Manual B002 ETL only, with a separate read-only status command."""
import argparse
import hashlib
import json
from lambdas.validator import fetch
from redshift import reconcile_b001 as r
from redshift.reconcile_b001 import require

RAW = 'ws-retail-raw-' + r.ACCOUNT
VALID = 'ws-retail-validated-' + r.ACCOUNT
SHA = r.APPROVED['B002']
COUNTS = dict(customer_visit=5063, event=720, sales=3541, sales_detail=10549, weather_store=21900)
ARN = f'arn:aws:states:{r.REGION}:{r.ACCOUNT}:stateMachine:ws-retail-workflow'
NAME = 'ws-manual-B002-' + SHA
EXEC = ARN.replace(':stateMachine:', ':execution:') + ':' + NAME


def payload(version):
    require(isinstance(version,str) and version not in ('','null'), 'Missing B002 version')
    return dict(batch_id='B002', sequence_no=2, bucket=RAW, key='B002/manifest.json',
                version_id=version, expected_sha256=SHA)


def preview(session):
    r.paused(session)
    db = session.client('dynamodb')
    require(r.read(db,r.SLOT) is None, 'Pipeline busy')
    row = r.read(db,r.KEY)
    require(row is not None, 'Missing ledger')
    r.check(row)
    s3 = session.client('s3')
    for batch in ('B001','B002'):
        blob, version = fetch(s3, RAW, batch+'/manifest.json',32768)
        require(hashlib.sha256(blob).hexdigest()==r.APPROVED[batch], 'Wrong manifest '+batch)
        manifest = json.loads(blob)
        require(manifest['batch_id']==batch, 'Wrong batch')
        for entry in manifest['files']:
            data,_ = fetch(s3,RAW,entry['key'],entry['bytes'])
            require(hashlib.sha256(data).hexdigest()==entry['sha256'], 'Changed '+entry['key'])
    require({f['key']:f['rows'] for f in manifest['files']} ==
            {'B002/'+k+'.csv':v for k,v in COUNTS.items()}, 'Unexpected B002 files')
    for zone in ('validated','quarantine'):
        page=s3.list_objects_v2(Bucket='ws-retail-'+zone+'-'+r.ACCOUNT,Prefix='reports/B002/',MaxKeys=1)
        require(not page.get('Contents'), 'B002 report exists. Use status before any further action.')
    print('B002_VERSION',version)
    print('B002_ETL_PREVIEW_OK 5 files 41773 rows')
    return payload(version)


def validated_bytes(s3,key,limit):
    obj=s3.get_object(Bucket=VALID,Key=key)
    with obj['Body'] as body:
        data=body.read(limit+1)
    require(len(data)==obj['ContentLength']<=limit, 'Bad object size '+key)
    return data


def verify(s3,result):
    require(result['stateMachineArn']==ARN and result['executionArn']==EXEC,'Wrong execution')
    event=json.loads(result['input'])
    require(event==payload(event['version_id']), 'Unexpected execution input')
    output=json.loads(result['output'])
    v,q,run=output['validation'],output['quality'],output['etl']['run']
    require((v['state'],v['batch_id'],v['manifest_version'],v['manifest_sha256'],
             v['file_count'],v['source_rows'])==('VALIDATED','B002',event['version_id'],SHA,5,41773),
            'Unexpected validation')
    key=f'reports/B002/{run}.json'
    require(q==dict(state='VALIDATED',batch_id='B002',rows=41773,file_count=5,error_count=0,
                    report_bucket=VALID,report_key=key,run=run), 'Unexpected quality '+str(q))
    report=json.loads(validated_bytes(s3,key,65536))
    require((report['state'],report['batch_id'],report['run'],report['sha256'],report['manifest_version'],
             report['rows'],report['errors'])==('VALIDATED','B002',run,SHA,event['version_id'],41773,[]),
            'Report mismatch')
    files=report['files']
    require(len(files)==5 and {f['table']:f['rows'] for f in files}==COUNTS, 'Table counts mismatch')
    for f in files:
        path=f"tables/{f['table']}/batch_partition=B002/run={run}/part-00000.parquet"
        require(f['key']==path and 8<=f['bytes']<=16777216,'Unexpected Parquet path or size')
        data=validated_bytes(s3,path,f['bytes'])
        require(len(data)==f['bytes'] and data[:4]==data[-4:]==b'PAR1'
                and hashlib.sha256(data).hexdigest()==f['sha256'], 'Bad file '+path)
    print(json.dumps(q,indent=2))
    print('ETL_B002_OK')
    return report


def run(session,action):
    require(action in ('preview','start','status'), 'Invalid action')
    require(session.region_name==r.REGION and session.client('sts').get_caller_identity()['Account']
            ==r.ACCOUNT,'Wrong account or region')
    sf=session.client('stepfunctions')
    if action=='status':
        result=sf.describe_execution(executionArn=EXEC)
        print('B002_EXECUTION',result['status'])
        if result['status']=='RUNNING':
            return
        require(result['status']=='SUCCEEDED',str((result.get('error'),result.get('cause'))))
        verify(session.client('s3'),result)
        return
    event=preview(session)
    if action=='start':
        print('Expected execution',EXEC,flush=True)
        response=sf.start_execution(stateMachineArn=ARN,name=NAME,input=json.dumps(event,sort_keys=True))
        print('B002_STARTED',response['executionArn'])


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['preview','start','status'])
    args=parser.parse_args()
    import boto3
    run(boto3.Session(region_name=r.REGION),args.action)
