"""Isolated output storage and dormant Glue job for fresh B004/B005 executions."""
import argparse
import hashlib
import json
from pathlib import Path
from infrastructure import activation_gate as gate, build_etl
from redshift.reconcile_b001 import ACCOUNT, REGION, require

STACK = 'ws-retail-e2e-storage'
JOB = 'ws-retail-e2e-etl'
PATH = Path(__file__).with_suffix('.json')
RAW = 'ws-retail-raw-'+ACCOUNT


def script():
    code = build_etl.bundle()
    old = "Bucket=f'ws-retail-{zone}-{account}', Key=key"
    require(code.count(old)==1 and code.count("['BATCH_ID', 'MANIFEST_VERSION', 'RUN_TOKEN']")==1,
            'Review Glue bindings')
    code = code.replace(old,"Bucket=args['E2E_BUCKET'], Key=zone+'/'+key")
    code = code.replace("'RUN_TOKEN']", "'RUN_TOKEN', 'E2E_BUCKET']",1)
    guard = "    require(args['BATCH_ID'] in ('B004','B005'), 'Unexpected E2E batch')\n"
    code = code.replace('    report = process(args',guard+'    report = process(args')
    require(code.count(guard)==1 and code.count('s3.put_object(')==1,'Review E2E writer')
    compile(code,'e2e.py','exec')
    return code.encode('utf8')


def key():
    return 'scripts/'+hashlib.sha256(script()).hexdigest()+'.py'


def template():
    doc = json.loads(PATH.with_name('glue.json').read_text(encoding='utf8'))
    res = doc['Resources']
    require(set(res)=={'RetailJob','GlueRole'},'Review Glue stack')
    res['Scratch'] = dict(Type='AWS::S3::Bucket',Properties=dict(
        PublicAccessBlockConfiguration=dict(BlockPublicAcls=True,BlockPublicPolicy=True,
            IgnorePublicAcls=True,RestrictPublicBuckets=True),
        BucketEncryption=dict(ServerSideEncryptionConfiguration=[dict(
            ServerSideEncryptionByDefault=dict(SSEAlgorithm='AES256'))])))
    def sub(value):
        return {'Fn::Sub':value}
    def allow(actions,resources):
        return dict(Effect='Allow',Action=actions,Resource=resources)
    path = key()
    role = res['GlueRole']['Properties']
    root = 'arn:aws:s3:::'+RAW
    scratch = '${Scratch.Arn}/'
    role['Policies'] = [dict(PolicyName='IsolatedEtl',PolicyDocument=dict(Version='2012-10-17',
        Statement=[
            allow(['s3:GetBucketLocation','s3:ListBucket'],[root,{'Fn::GetAtt':['Scratch','Arn']}]),
            allow(['s3:GetObject','s3:GetObjectVersion'],[root+'/'+b+'/*' for b in ('B001','B004','B005')]),
            allow(['s3:GetObject'],[sub(scratch+path)]),
            allow(['s3:PutObject'],[sub(scratch+p) for p in ('validated/tables/*',
                'validated/reports/*','quarantine/reports/*')]),
            allow(['s3:GetObject','s3:PutObject','s3:DeleteObject','s3:AbortMultipartUpload'],
                  [sub(scratch+'temp/*')]),
            allow(['logs:CreateLogGroup','logs:CreateLogStream','logs:PutLogEvents'],
                  [sub('arn:aws:logs:${AWS::Region}:${AWS::AccountId}:log-group:/aws-glue/*')])
        ]))]
    job = res['RetailJob']['Properties']
    job['Name'] = JOB
    job['Command']['ScriptLocation'] = sub('s3://${Scratch}/'+path)
    job['DefaultArguments']['--TempDir'] = sub('s3://${Scratch}/temp/')
    job['NonOverridableArguments'] = {'--E2E_BUCKET':{'Ref':'Scratch'}}
    require(job['MaxRetries']==0 and job['NumberOfWorkers']==2 and job['Timeout']==10
            and job['ExecutionProperty']['MaxConcurrentRuns']==1,'Review job limits')
    return doc


def target(session,doc):
    cf = session.client('cloudformation')
    gate.access.a.template(cf,STACK,doc)
    ids = {i['LogicalResourceId']:i['PhysicalResourceId'] for i in
           cf.list_stack_resources(StackName=STACK)['StackResourceSummaries']}
    bucket = ids['Scratch']
    require(set(ids)==set(doc['Resources']) and bucket.startswith(STACK+'-scratch-')
            and ids['RetailJob']==JOB and ids['GlueRole'].startswith(STACK+'-GlueRole-'),
            'Unexpected E2E resources')
    job = session.client('glue').get_job(JobName=JOB)['Job']
    require(job['Role']==gate.access.a.ROLE+ids['GlueRole'] and
            job['NonOverridableArguments']=={'--E2E_BUCKET':bucket} and
            job['Command']['ScriptLocation']=='s3://'+bucket+'/'+key() and
            job['DefaultArguments']['--TempDir']=='s3://'+bucket+'/temp/', 'Check isolated job')
    return bucket


def artifact(s3,bucket,install):
    require(bucket.startswith(STACK+'-scratch-'),'Wrong target')
    args = dict(Bucket=bucket,Key=key(),ExpectedBucketOwner=ACCOUNT)
    if install:
        s3.put_object(**args,Body=script(),IfNoneMatch='*',ContentType='text/x-python')
    with s3.get_object(**args)['Body'] as stream:
        require(stream.read(len(script())+1)==script(),'Script mismatch')
    print('E2E_SCRIPT_OK',bucket,key())


def run(action,session=None):
    require(action in ('plan','preview','install','verify'),'Unknown action')
    doc = template()
    require(json.loads(PATH.read_text(encoding='utf8'))==doc,'Review e2e_storage.json')
    print('E2E_STORAGE_PLAN_OK 3 resources NO_JOB_RUN NO_SQL')
    if action=='plan':
        return
    gate.audit(session)
    if action=='preview':
        glue = session.client('glue')
        try:
            glue.get_job(JobName=JOB)
        except glue.exceptions.EntityNotFoundException:
            print('E2E_STORAGE_PREVIEW_OK CREATE ISOLATED_OUTPUTS')
            return
        raise RuntimeError('Existing E2E job. Inspect first.')
    bucket = target(session,doc)
    artifact(session.client('s3'),bucket,action=='install')
    print('E2E_STORAGE_OK',action,'NO_JOB_RUN')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','install','verify'])
    mode = parser.parse_args().action
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(mode,aws)
