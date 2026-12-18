"""Install fixed warehouse routines, then verify committed batches as WorkflowRole."""
import argparse
from . import auto_stage, dispatch_preflight, procedure_access as access
from redshift import warehouse_commit as wc, setup_schema as db, reconcile_b005 as history
from redshift.reconcile_b001 import REGION, require

LOOKUP = """SELECT CAST(f.proname AS VARCHAR(128)), CAST(f.prosrc AS VARCHAR(65535)),
f.prosecdef, CAST(u.usename AS VARCHAR(128)), f.pronargs
FROM pg_proc_info f JOIN pg_namespace n ON n.oid=f.pronamespace JOIN pg_user u ON u.usesysid=f.proowner
WHERE n.nspname='ws_etl' AND f.prokind='p' AND f.proname IN (""" + ','.join(
    "'"+name+"'" for name in [*wc.NAMES.values(),wc.ENTRY])+')'


def catalog(api,conn):
    rows=access.read(api,conn,LOOKUP)
    owners=access.read(api,conn,f"SELECT usesuper FROM pg_user WHERE usename='{wc.OWNER}'")
    mutex=access.read(api,conn,"""SELECT CAST(u.usename AS VARCHAR(128)) FROM pg_class c
        JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_user u ON u.usesysid=c.relowner
        WHERE n.nspname='ws_etl' AND c.relname='commit_mutex_v1' AND c.relkind='r'""")
    if not rows and not owners and not mutex:
        return 0
    require(len(owners)==len(mutex)==1 and not access.p.flag(owners[0][0])
            and mutex[0][0]['stringValue']==wc.OWNER, 'Review owner and mutex')
    expected=wc.bodies()
    names=set()
    for name,body,security,owner,argc in rows:
        key=name['stringValue']
        require(key in expected and key not in names and owner['stringValue']==wc.OWNER
                and body['stringValue'].strip()==expected[key] and access.p.flag(security)==(key==wc.ENTRY)
                and argc['longValue']==(4 if key==wc.ENTRY else 0),'Procedure conflict: '+key)
        names.add(key)
    if names==set(list(wc.NAMES.values())[:2]):
        return 1
    require(names==set(expected),'Unexpected partial installation')
    return 2


def replay(user):
    access.plan(user)
    sql=[f"SET LOCAL SESSION AUTHORIZATION '{user}'"]
    for b in wc.MODULES:
        sha=wc.EXPECTED[b][0]
        sql.append(f"CALL ws_etl.{wc.ENTRY}('{b}','00000000-0000-0000-0000-000000000000','{sha}','verify')")
    return sql


def submit(api,conn,sql,label):
    sid=api.batch_execute_statement(**conn,Sqls=sql,StatementName='ws-commit-'+label)['Id']
    db.wait(api,sid)


def run(action,session=None):
    require(action in ('plan','preview','install','verify'),'Unknown action')
    if action=='plan':
        for i,g in enumerate(wc.groups('IAMR:ws-retail-workflow-WorkflowRole-Preview'),1):
            print('DDL_GROUP',i,len(g),'statements')
        print('WAREHOUSE_COMMIT_PLAN_OK')
        return
    auto_stage.run(session,'verify')
    user=access.p.targets(session.client('stepfunctions'))[access.p.MAIN]
    api=session.client('redshift-data')
    conn=db.connection(session.client('redshift-serverless'))
    groups=wc.groups(user)
    state=catalog(api,conn)
    print('COMMIT_CATALOG',['NEW','GROUP_1_ONLY','VERIFIED'][state])
    if action=='preview':
        for group in groups[state:]:
            for q in group:
                print(q.splitlines()[0])
        print('WAREHOUSE_COMMIT_PREVIEW_OK')
        return
    if action=='install':
        for index in range(state,len(groups)):
            dispatch_preflight.check(session)
            submit(api,conn,groups[index],str(index+1))
            require(catalog(api,conn)==index+1,'Unexpected DDL state')
            print('DDL_GROUP_OK',index+1)
        print('WAREHOUSE_COMMIT_INSTALL_OK')
        return
    require(state==2,'Install both groups before verification')
    submit(api,conn,replay(user),'verify')
    print('COMMIT_REPLAY_OK B001 B002 B003 B004')
    history.verify_storage(api,conn)
    dispatch_preflight.check(session)
    print('WAREHOUSE_COMMIT_VERIFY_OK')


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','install','verify'])
    action=parser.parse_args().action
    session=None
    if action!='plan':
        import boto3
        session=boto3.Session(region_name=REGION)
    run(action,session)
