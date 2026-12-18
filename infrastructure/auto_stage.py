"""Review the staging migration separately from updating the main workflow."""
import argparse
import json
from infrastructure import workflow_copy as previous, build_staging as build
from redshift import stage_procedure as sp, copy_identity as ci
from redshift.reconcile_b001 import REGION, require

call = previous.call
EXEC = call.w.ARN.replace(':stateMachine:', ':execution:') + ':' + build.NAME
LOOKUP = """SELECT CAST(f.prosrc AS VARCHAR(65535)), f.prosecdef, CAST(u.usename AS VARCHAR(128))
FROM pg_proc_info f JOIN pg_namespace n ON f.pronamespace=n.oid JOIN pg_user u ON u.usesysid=f.proowner
WHERE n.nspname='ws_etl' AND f.proname='sp_stage_v1' AND f.prokind='p'"""


def installed(api, conn, arn, *, review=False):
    rows = ci.access.read(api,conn,LOOKUP)
    owners = ci.access.read(api,conn,f"SELECT usesuper FROM pg_user WHERE usename='{sp.OWNER}'")
    receipts = ci.access.read(api,conn,"""SELECT COUNT(*) FROM information_schema.tables
WHERE table_schema='ws_etl' AND table_name='stage_receipt_v1' AND table_type='BASE TABLE'""")[0][0]['longValue']
    mutex = ci.access.read(api,conn,
        """SELECT CAST(u.usename AS VARCHAR(128)) FROM pg_class c
        JOIN pg_namespace n ON c.relnamespace=n.oid JOIN pg_user u ON u.usesysid=c.relowner
        WHERE n.nspname='ws_etl' AND c.relname='stage_mutex_v1' AND c.relkind='r'""")
    if not rows and not owners and not receipts and not mutex:
        return False
    require(receipts==len(owners)==len(rows)==1 and not ci.access.p.flag(owners[0][0])
            and ci.access.p.flag(rows[0][1]) and rows[0][2]['stringValue']==sp.OWNER,
            'Owner or procedure conflict. No automatic replacement.')
    actual = rows[0][0]['stringValue'].strip()
    expected = sp.body(arn)
    legacy = not mutex and actual == expected.replace(sp.NEW_LOCK, sp.OLD_LOCK)
    ready = (len(mutex)==1 and mutex[0][0]['stringValue']==sp.OWNER and actual==expected)
    require(ready or (review and legacy), 'Unexpected procedure or lock table. Review before migration.')
    result = ci.access.read(api,conn,'SELECT '+sp.copy_check(arn))
    require(len(result)==1 and ci.access.p.flag(result[0][0]), 'Stage owner lacks COPY role access')
    print('STAGE_OWNER_COPY_OK')
    if legacy:
        return 'LEGACY'
    return True


def status(sf):
    result = sf.describe_execution(executionArn=EXEC)
    print('STAGE_REPLAY_EXECUTION',result['status'])
    if result['status']=='RUNNING':
        return False
    require(result['status']=='SUCCEEDED',str((result.get('error'),result.get('cause'))))
    out = json.loads(result['output'])
    s = out['staging']
    require(out['stagePlan']['intent']=='verify' and s['state']=='STAGE_VERIFIED'
            and s['batch']=='B004' and s['run']==build.base.COPY_RUN and s['statement_id']
            and out['stageResult']['Status']=='FINISHED','Unexpected replay output')
    print(json.dumps(s,indent=2))
    print('STAGE_REPLAY_OK')
    return True


def prepare(session, sf):
    require(ci.access.run(session,'preview') is True, 'Probe schema missing')
    require(previous.status(sf), 'Wait for Phase 10.13')
    users = ci.access.p.targets(sf)
    arn = ci.copy_role(session)
    conn = ci.base.db.connection(session.client('redshift-serverless'))
    api = session.client('redshift-data')
    cf = session.client('cloudformation')
    stack = cf.describe_stacks(StackName=call.w.perms.MAIN)['Stacks'][0]
    wg = session.client('redshift-serverless').get_workgroup(workgroupName='ws-retail-wg')['workgroup']
    require(stack['StackStatus']=='UPDATE_COMPLETE' and any(x['ParameterKey']=='WorkgroupArn'
            and x['ParameterValue']==wg['workgroupArn'] for x in stack['Parameters']), 'Check stack')
    current = cf.get_template(StackName=call.w.perms.MAIN,TemplateStage='Original')['TemplateBody']
    if isinstance(current,str):
        current = json.loads(current)
    proposed = build.generate()
    require(proposed==json.loads(build.PATH.read_text(encoding='utf-8')), 'Rebuild staging template')
    supported = current in (build.base.generate(),build.prior_stage(),proposed)
    if not supported:
        from infrastructure import build_commit
        require(current==build_commit.generate(),'Unexpected stack template')
        proposed=current
    live = json.loads(sf.describe_state_machine(stateMachineArn=call.w.ARN)['definition'])
    require(live==json.loads(call.w.resolved(current,live)),'Live definition changed')
    check = sf.validate_state_machine_definition(definition=call.w.resolved(proposed,live),type='STANDARD')
    require(check['result']=='OK',str(check.get('diagnostics')))
    report = ci.base.sources(session,build.base.COPY_RUN)
    previous.check_sql(report,users[call.w.perms.MAIN])
    prior = sf.describe_execution(executionArn=ci.base.stage.etl.EXEC)
    validation = json.loads(prior['output'])['validation']
    require(validation['batch_id']=='B004' and validation['manifest_version']==report['manifest_version'],
            'B004 identity mismatch')
    return api,conn,arn,users[call.w.perms.MAIN],current==proposed,validation


def run(session, action, *, existing_copy=False):
    require(not existing_copy or action in ('preview','install'), 'COPY option only for preview/install')
    require(action in ('preview','install','repair-lock','start','status','verify'),'Invalid action')
    sf = session.client('stepfunctions')
    if action=='status':
        return status(sf)
    if action=='verify':
        require(status(sf),'Wait for replay')
    api,conn,arn,user,deployed,validation = prepare(session,sf)
    exists = installed(api,conn,arn,review=True)
    if exists == 'LEGACY':
        require(not deployed and action in ('preview','repair-lock'), 'Use preview then repair-lock')
        require(ci.access.read(api,conn,'SELECT COUNT(*) FROM ws_etl.stage_receipt_v1')[0][0]['longValue']==0,
                'Unexpected receipts')
        ddl = sp.repair(user,arn)
        print('STAGE_PROCEDURE LOCK_UPDATE_REQUIRED')
        for sql in ddl:
            print(sql.splitlines()[0])
        if action=='preview':
            print('AUTO_STAGE_PREVIEW_OK')
            return
        ci.base.history.verify_storage(api,conn)
        ci.base.dispatch_preflight.check(session)
        sid = api.batch_execute_statement(**conn,Sqls=ddl,StatementName='ws-stage-lock-v2')['Id']
        ci.base.db.wait(api,sid)
        require(installed(api,conn,arn) is True,'Lock repair incomplete')
        print('STAGE_LOCK_REPAIR_OK')
        return
    if action=='repair-lock':
        require(exists is True, 'Missing original procedure')
        print('STAGE_LOCK_ALREADY_VERIFIED')
        return
    ddl = sp.install(user,arn,existing_copy=existing_copy)
    if existing_copy:
        print('COPY_ACCESS EXISTING_ONLY')
    print('WORKFLOW_TEMPLATE', 'DEPLOYED' if deployed else 'UPDATE_REQUIRED')
    print('STAGE_PROCEDURE', 'VERIFIED' if exists else 'NEW')
    if action=='preview':
        if not exists:
            for q in ddl:
                print(q.splitlines()[0])
        print('AUTO_STAGE_PREVIEW_OK')
        return
    ci.base.history.verify_storage(api,conn)
    if action=='install':
        if not exists:
            require(not deployed,'Review out-of-order workflow deployment')
            sid = api.batch_execute_statement(**conn,Sqls=ddl,StatementName='ws-stage-setup-v1')['Id']
            ci.base.db.wait(api,sid)
            require(installed(api,conn,arn),'Missing procedure')
        print('AUTO_STAGE_INSTALL_OK')
        return
    require(exists and deployed, 'Install procedure and deploy reviewed template first')
    require(ci.access.read(api,conn,'SELECT COUNT(*) FROM ws_etl.stage_receipt_v1')[0][0]['longValue']==0,
            'Expected empty receipt table during committed replay')
    ci.base.dispatch_preflight.check(session)
    if action=='start':
        payload = dict(stage_replay=build.base.COPY_RUN,prior_validation=validation)
        result = sf.start_execution(stateMachineArn=call.w.ARN,name=build.NAME,input=json.dumps(payload))
        print('STAGE_REPLAY_STARTED',result['executionArn'])
    else:
        print('AUTO_STAGE_VERIFY_OK')


if __name__ == '__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['preview','install','repair-lock','start','status','verify'])
    parser.add_argument('--existing-copy',action='store_true',
                        help='Require existing COPY access without changing ASSUMEROLE grants')
    args=parser.parse_args()
    import boto3
    run(boto3.Session(region_name=REGION),args.action,existing_copy=args.existing_copy)
