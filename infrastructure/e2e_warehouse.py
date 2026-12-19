"""Temporary Redshift reconstruction. Only probe submits SQL."""
import argparse
import json
import re
from pathlib import Path
from infrastructure import e2e_etl as etl
from redshift import warehouse_rehearsal as wh, copy_identity as identity
from redshift.reconcile_b001 import REGION, require

STACK = 'ws-retail-e2e-copy'
POLICY = 'RetailE2EReadB004'
PATH = Path(__file__).with_suffix('.json')
TABLES = ('customer','employee','product')
PATTERNS = dict(ScratchBucket='ws-retail-e2e-storage-scratch-[a-z0-9]+',
                CopyRoleName='ws-retail-redshift-CopyRole-[A-Za-z0-9]+',
                RunId='[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}')


def path(table,token):
    return f'validated/tables/{table}/batch_partition=B004/run={token}/part-00000.parquet'


def policy(bucket,token,sub=False):
    def ref(s):
        return {'Fn::Sub':s} if sub else s
    root = 'arn:aws:s3:::'+bucket
    return dict(Version='2012-10-17',Statement=[
        dict(Effect='Allow',Action=['s3:GetBucketLocation','s3:ListBucket'],Resource=ref(root)),
        dict(Effect='Allow',Action='s3:GetObject',
             Resource=[ref(root+'/'+path(t,token)) for t in TABLES])])


def template():
    props = dict(PolicyName=POLICY,Roles=[{'Ref':'CopyRoleName'}],
                 PolicyDocument=policy('${ScratchBucket}','${RunId}',True))
    return dict(AWSTemplateFormatVersion='2010-09-09',
                Parameters={k:dict(Type='String',AllowedPattern=v) for k,v in PATTERNS.items()},
                Resources=dict(ScratchRead=dict(Type='AWS::IAM::Policy',Properties=props)))


def groups(bucket,token):
    require(re.fullmatch(PATTERNS['ScratchBucket'],bucket) and re.fullmatch(PATTERNS['RunId'],token),
            'Invalid scratch location')
    result = wh.plan()
    original = result['B004']
    prefix = wh.PREFIX
    require(original[:3]==[f"INSERT INTO {prefix}stg_{t} SELECT * FROM stg.{t} WHERE batch_id='B004'"
                            for t in TABLES], 'Unexpected B004 source plan')
    sql = [f'CREATE TEMP TABLE {prefix}source_guard (ok INTEGER NOT NULL)']
    for t in TABLES:
        target = prefix+'stg_'+t
        uri = 's3://'+bucket+'/'+path(t,token)
        sql.append(f"COPY {target} FROM '{uri}' IAM_ROLE default FORMAT AS PARQUET")
        guard = (f"INSERT INTO {prefix}source_guard SELECT CASE WHEN "
                 f"(SELECT COUNT(*) FROM {target} WHERE batch_id='B004')=1 AND "
                 f"(SELECT COUNT(*) FROM {target} WHERE batch_id='B004' AND {identity.EXPECTED[t]})=1 "
                 "THEN 1 ELSE NULL END")
        wh.validate([guard])
        sql.append(guard)
    result['B004'] = sql+original[3:]
    require(len(result['B004'])<=40 and sum(len(q.encode()) for q in result['B004'])<95000,
            'Review batch size')
    return result


def bindings(session):
    etl.run('verify','B005',session)
    bucket = etl.storage.target(session,etl.storage.template())
    s3 = session.client('s3')
    token = json.loads(etl.read(s3,bucket,etl.receipt('B004')))['--RUN_TOKEN']
    role = identity.copy_role(session).split('/')[-1]
    values = dict(ScratchBucket=bucket,RunId=token,CopyRoleName=role)
    require(all(re.fullmatch(v,values[k]) for k,v in PATTERNS.items()),'Review bindings')
    return values


def access(session,values,create):
    iam = session.client('iam')
    role = values['CopyRoleName']
    if create:
        try:
            iam.get_role_policy(RoleName=role,PolicyName=POLICY)
        except iam.exceptions.NoSuchEntityException:
            return
        raise RuntimeError('Existing policy. Do not overwrite.')
    cf = session.client('cloudformation')
    etl.storage.gate.access.a.template(cf,STACK,template())
    stack = cf.describe_stacks(StackName=STACK)['Stacks'][0]
    require({p['ParameterKey']:p['ParameterValue'] for p in stack['Parameters']}==values,
            'Stack parameters differ')
    actual = iam.get_role_policy(RoleName=role,PolicyName=POLICY)['PolicyDocument']
    require(actual==policy(values['ScratchBucket'],values['RunId']),'Review COPY permissions')


def run(action,session=None):
    require(action in ('plan','preview','verify','probe'),'Unexpected action')
    require(json.loads(PATH.read_text(encoding='utf8'))==template(),'Review template')
    groups('ws-retail-e2e-storage-scratch-example','00000000-0000-4000-8000-000000000000')
    print('E2E_WAREHOUSE_PLAN_OK 1 inline policy 3 objects TEMP_ONLY')
    if action=='plan':
        return
    values = bindings(session)
    queries = groups(values['ScratchBucket'],values['RunId'])
    access(session,values,action=='preview')
    if action!='probe':
        print('E2E_PARAMETERS',json.dumps(values,sort_keys=True))
        print('E2E_WAREHOUSE_'+action.upper()+'_OK NO_SQL')
        return
    before = etl.storage.gate.access.a.snapshot(session)
    api = session.client('redshift-data')
    conn = wh.db.connection(session.client('redshift-serverless'))
    wh.rehearse(api,conn,queries)
    wh.history.verify_storage(api,conn)
    require(etl.storage.gate.access.a.snapshot(session)==before,'Main ledger changed')
    print('E2E_WAREHOUSE_PROBE_OK 3 B004 files 4 temporary commits NO_B005')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','verify','probe'])
    mode = parser.parse_args().action
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(mode,aws)
