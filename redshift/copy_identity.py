"""Test B004 temporary COPY under the workflow database identity without grants."""
import argparse
import re

from infrastructure import procedure_access as access
from redshift import copy_probe as base
from redshift.reconcile_b001 import ACCOUNT, REGION, require

EXPECTED = {
    'customer': "customer_id=1 AND full_name='Allison Hill' AND age=55 AND gender='Female' "
                "AND location='Halifax' AND customer_membership='Platinum'",
    'employee': "employee_id=1 AND employee_name='Jennifer Graham' AND age=32 "
                "AND gender='Female' AND schedule_id=1 AND store_id=1",
    'product': "product_id=1 AND product_name='Mood Enhancer with Magnesium' "
               "AND price=20.44 AND main_ingredient='Magnesium'",
}


def copy_role(session):
    role = session.client('cloudformation').describe_stack_resource(
        StackName='ws-retail-redshift', LogicalResourceId='CopyRole')['StackResourceDetail']
    name = role['PhysicalResourceId']
    require(role['ResourceType'] == 'AWS::IAM::Role' and
            re.fullmatch('ws-retail-redshift-CopyRole-[a-zA-Z0-9]+', name), 'Unexpected COPY role')
    arn = f'arn:aws:iam::{ACCOUNT}:role/{name}'
    ns = session.client('redshift-serverless').get_namespace(namespaceName=base.db.NS)['namespace']
    require(ns['defaultIamRoleArn'] == arn, 'Default role differs from stack CopyRole')
    return arn


def privileges(api, conn, user, arn):
    access.plan(user)
    require(re.fullmatch(f'arn:aws:iam::{ACCOUNT}:role/ws-retail-redshift-CopyRole-[a-zA-Z0-9]+', arn),
            'Invalid COPY ARN')
    sql = (f"SELECT has_database_privilege('{user}', 'retail', 'TEMPORARY'), "
           f"has_assumerole_privilege('{user}', '{arn}', 'COPY')")
    rows = access.read(api, conn, sql)
    require(len(rows) == 1 and len(rows[0]) == 2, 'Unexpected permission result')
    temp, copy = map(access.p.flag, rows[0])
    print('WORKFLOW_TEMPORARY', temp)
    print('WORKFLOW_ASSUMEROLE_COPY', copy)
    return temp and copy


def statements(report, user):
    # Use the same two tested, transaction-local identity statements as Phase 10.9.
    _, identity, _ = access.plan(user)
    plan = base.stage.manifests(report)
    ddl, _ = base.db.plan(base.db.DDL.read_text(encoding='utf-8-sig'))
    sql = identity + ['CREATE TEMP TABLE ws_identity_guard (ok INTEGER NOT NULL)']
    for table, predicate in EXPECTED.items():
        target = 'ws_identity_'+table
        prefix = f'CREATE TABLE IF NOT EXISTS stg.{table} ('
        source = next(d for d in ddl if d.startswith(prefix))
        columns = source[len(prefix):-len(') DISTSTYLE AUTO')]
        key = plan[table][0]
        sql.extend([
            f'CREATE TEMP TABLE {target} ({columns}) DISTSTYLE EVEN',
            f"COPY {target} FROM 's3://{base.stage.etl.VALID}/{key}' IAM_ROLE default FORMAT AS PARQUET MANIFEST",
            f"""INSERT INTO ws_identity_guard
SELECT CASE WHEN COUNT(*)=1 AND COUNT(CASE WHEN batch_id='B004' AND {predicate}
 THEN 1 END)=1 THEN 1 ELSE NULL END FROM {target}"""
        ])
    return sql


def run(session, action, requested):
    require(action in ('preview', 'probe'), 'Invalid action')
    require(re.fullmatch(base.stage.UUID, requested), 'Wrong run format')
    require(access.run(session, 'preview') is True, 'Missing access probe')
    user = access.p.targets(session.client('stepfunctions'))[access.p.MAIN]
    report = base.sources(session, requested)
    sql = statements(report, user)
    arn = copy_role(session)
    print('DB_USER', user)
    print('COPY_ROLE', arn)
    api = session.client('redshift-data')
    conn = base.db.connection(session.client('redshift-serverless'))
    if not privileges(api, conn, user, arn):
        print('COPY_IDENTITY_BLOCKED no grants made')
        require(action == 'preview', 'Missing database privileges')
        return
    print('COPY_IDENTITY_PLAN_OK', requested, len(sql), 'statements')
    if action == 'preview':
        return
    base.history.verify_storage(api, conn)
    require(base.sources(session, requested) == report and copy_role(session) == arn,
            'Source evidence or COPY role changed')
    sid = api.batch_execute_statement(**conn, Sqls=sql, StatementName='ws-b004-copy-identity')['Id']
    base.db.wait(api, sid)
    print('WORKFLOW_DB_TEMP_COPY_MATCH 3 rows')
    base.history.verify_storage(api, conn)
    base.dispatch_preflight.check(session)
    print('COPY_IDENTITY_OK')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview', 'probe'])
    parser.add_argument('--run', required=True)
    args = parser.parse_args()
    import boto3
    run(boto3.Session(region_name=REGION), args.action, args.run)
