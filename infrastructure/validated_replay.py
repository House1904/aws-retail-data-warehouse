"""Operator-driven B004 replay. No scheduler changes or new Step Functions execution."""
import argparse
import json
import re

from infrastructure import auto_commit as commit, auto_stage as stage, build_commit as build
from infrastructure import dispatcher_access as access, redshift_permissions as perms
from infrastructure.manifest_backfill import PINNED
from redshift import copy_probe, setup_schema as db
from redshift.reconcile_b001 import REGION, require

BATCH = 'B004'
VERSION = PINNED[BATCH]
RUN, SHA = build.RUN, build.SHA
ETL = copy_probe.stage.etl
LABEL = 'ws-validated-replay-b004-verify'


def plan():
    resources = build.generate()['Resources']
    names = [resources[key]['Properties']['FunctionName'] for key in ('Validator','Reader')]
    require(names == ['ws-retail-validator','ws-retail-quality-report']
            and build.NAME == 'commit-replay-b004-v1' and ETL.SHA == SHA
            and RUN == 'b2b0e8b2-c0c6-45be-a8e1-f5869daa4e40', 'Review B004 replay bindings')
    print('VALIDATED_REPLAY_PLAN_OK B004 VERIFY_ONLY NO_GLUE')
    return names


def invoke(client, name, event):
    response = client.invoke(FunctionName=name, InvocationType='RequestResponse',
                             Payload=json.dumps(event).encode())
    require(response['StatusCode']==200 and not response.get('FunctionError'), 'Lambda failed '+name)
    return json.loads(response['Payload'].read())


def proof(session):
    report = copy_probe.sources(session, RUN)
    require(report['manifest_version']==VERSION and report['sha256']==SHA, 'Report identity drift')
    items = copy_probe.stage.manifests(report)
    hashes = ''.join(copy_probe.stage.digest(items[t][1]) for t in copy_probe.TABLES)
    require(re.fullmatch('[0-9a-f]{192}', hashes), 'Unexpected COPY digest')
    return dict(batch=BATCH, run=RUN, sha=SHA, hashes=hashes, intent='verify')


def validate(client, names, expected):
    validator, reader = names
    v = invoke(client,validator,ETL.payload(VERSION))
    keys = {BATCH+'/'+t+'.csv' for t in copy_probe.TABLES}
    require(v.get('state')=='VALIDATED' and v['batch_id']==BATCH and v['manifest_version']==VERSION
            and v['manifest_sha256']==SHA and v['file_count']==v['source_rows']==3
            and set(v['csv_versions'])==keys, 'Unexpected B004 validation')
    event = dict(validation=v,run=RUN)
    q = invoke(client,reader,event)
    require(q==dict(state='VALIDATED',batch_id=BATCH,run=RUN,rows=3,file_count=3,error_count=0,
                    report_bucket=ETL.VALID,report_key=f'reports/B004/{RUN}.json'), 'Quality mismatch')
    # Use the deployed Reader's reserved replay branch, never a normal write plan.
    result = invoke(client,reader,dict(event,mode='stage',execution=build.NAME))
    require(result==expected and result['intent']=='verify','Reader stage plan mismatch')
    print('B004_REAL_LAMBDAS_OK 3 rows 3 COPY manifests')


def statements(user, evidence):
    hashes = evidence['hashes']
    require(evidence==dict(batch=BATCH,run=RUN,sha=SHA,hashes=hashes,intent='verify')
            and re.fullmatch('[0-9a-f]{192}',hashes) and re.fullmatch('[0-9a-f]{64}',SHA),
            'Unsafe replay inputs')
    _, identity, _ = commit.access.plan(user)
    return identity + [
        f"CALL ws_etl.sp_stage_v1('B004','{RUN}','{SHA}','{hashes}','verify')",
        f"CALL ws_etl.sp_commit_v1('B004','{RUN}','{SHA}','verify')"]


def storage(api, conn):
    commit.history.verify_storage(api,conn)
    rows = commit.access.read(api,conn,'SELECT COUNT(*) FROM ws_etl.stage_receipt_v1')
    require(rows==[[{'longValue':0}]], 'Unexpected stage receipts')


def run(action, session=None):
    require(action in ('plan','preview','probe'), 'Unsupported action')
    names = plan()
    if action=='plan':
        return
    access.run('verify', session)
    main = access.a.snapshot(session)
    require(main['batches'][BATCH]['manifest_version']==VERSION,'Wrong ledger version')
    sf = session.client('stepfunctions')
    user = perms.identity(perms.MAIN, sf.describe_state_machine(stateMachineArn=access.a.workflow.ARN))
    conn = db.connection(session.client('redshift-serverless'))
    role = stage.ci.copy_role(session)
    evidence = proof(session)
    sql = statements(user, evidence)
    if action=='preview':
        print('VALIDATED_REPLAY_PREVIEW_OK B004 NO_SQL NO_INVOKE')
        return
    validate(session.client('lambda'), names, evidence)
    api = session.client('redshift-data')
    require(stage.installed(api,conn,role) is True and commit.catalog(api,conn)==2,
            'Unexpected stored procedures')
    storage(api,conn)
    require(access.a.snapshot(session)==main,'Ledger changed before replay')
    sid = api.batch_execute_statement(**conn,Sqls=sql,StatementName=LABEL)['Id']
    db.wait(api,sid)
    subs = api.describe_statement(Id=sid)['SubStatements']
    require(len(subs)==len(sql) and all(s['Status']=='FINISHED' for s in subs),'Incomplete SQL replay')
    print('B004_STAGE_COMMIT_VERIFY_OK',sid)
    storage(api,conn)
    require(access.a.snapshot(session)==main,'Ledger changed during replay')
    print('VALIDATED_REPLAY_OK B004 VERIFY_ONLY committed=4 rev=5')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','probe'])
    mode = parser.parse_args().action
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(mode,aws)
