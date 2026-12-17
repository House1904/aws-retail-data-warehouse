"""Phase 10.7. Read-only database privilege inventory for two state machines."""
import argparse
import json
import re

from infrastructure import dispatch_preflight
from redshift import setup_schema as db
from redshift.reconcile_b001 import ACCOUNT, REGION, require

CHECK = 'ws-retail-redshift-check'
MAIN = 'ws-retail-workflow'
PREFIX = f'arn:aws:states:{REGION}:{ACCOUNT}:stateMachine:'
ROLES = {CHECK: 'CheckRole', MAIN: 'WorkflowRole'}


def identity(machine, info):
    require(info['status'] == 'ACTIVE' and info['type'] == 'STANDARD', 'Inactive state machine')
    prefix = f'arn:aws:iam::{ACCOUNT}:role/{machine}-{ROLES[machine]}-'
    arn = info['roleArn']
    require(arn.startswith(prefix) and re.fullmatch('[A-Za-z0-9]+', arn[len(prefix):]),
            'Unexpected execution role for '+machine)
    return 'IAMR:'+arn.split('/')[-1]


def targets(sf):
    users = {name: identity(name, sf.describe_state_machine(stateMachineArn=PREFIX+name))
             for name in ROLES}
    run = sf.describe_execution(executionArn=PREFIX.replace(':stateMachine:', ':execution:')
                                +CHECK+':identity-v1')
    require(run['status'] == 'SUCCEEDED', 'Missing successful identity check')
    result = json.loads(run['output'])
    require(result['state'] == 'REDSHIFT_CONNECTED' and result['database'] == db.DB
            and result['db_user'] == users[CHECK], 'CheckRole identity mismatch')
    return users


def inventory():
    _, tables = db.plan(db.DDL.read_text(encoding='utf-8-sig'))
    checks = [('schema', name, op) for name in ('stg', 'dw', 'audit')
              for op in ('USAGE', 'CREATE')]
    checks += [('table', name, op) for name in sorted(tables)
               for op in ('SELECT', 'INSERT', 'UPDATE', 'DELETE', 'DROP', 'REFERENCES')]
    return checks


def query(users, checks):
    # PG_USER only. Keep the privilege functions on the leader node.
    names = list(users.values())
    require(len(names) == 2 and all(re.fullmatch('IAMR:[A-Za-z0-9-]+', u) for u in names),
            'Invalid principal')
    columns = ['CAST(usename AS VARCHAR(128))', 'usesuper']
    for kind, obj, op in checks:
        require(kind in ('schema', 'table') and re.fullmatch(r'[a-z_.0-9]+', obj)
                and re.fullmatch('[A-Z]+', op), 'Invalid check')
        columns.append(f"has_{kind}_privilege(usename, '{obj}', '{op}')")
    return "SELECT "+", ".join(columns)+" FROM pg_user WHERE usename IN ('"+"', '".join(names)+"')"


def flag(field):
    value = field.get('booleanValue', field.get('stringValue'))
    require(str(value).lower() in ('true', 'false', 't', 'f'), 'Unknown privilege value')
    return str(value).lower() in ('true', 't')


def report(users, checks, records):
    found = {}
    for row in records:
        user = row[0]['stringValue']
        require(user in users.values() and user not in found and len(row) == len(checks)+2,
                'Unexpected result shape')
        require(not flag(row[1]), 'Unexpected superuser '+user)
        found[user] = [obj+'.'+op for (_, obj, op), cell in zip(checks, row[2:]) if flag(cell)]
    require(users[CHECK] in found, 'Verified CheckRole missing from pg_user')
    for name, user in users.items():
        if user not in found:
            print(name, 'DB_USER_NOT_FOUND', user)
        else:
            print(name, 'DB_USER_FOUND', user)
            print('EFFECTIVE_PRIVILEGES', len(found[user]), *found[user])
    require(not any(found.values()), 'Review existing privileges before proceeding')
    print('REDSHIFT_PERMISSION_BASELINE_OK')


def run(session, action):
    require(action in ('preview', 'audit'), 'Invalid action')
    dispatch_preflight.check(session)
    users = targets(session.client('stepfunctions'))
    conn = db.connection(session.client('redshift-serverless'))
    checks = inventory()
    sql = query(users, checks)
    for name, principal in users.items():
        print(name, 'EXPECTED_DB_USER', principal)
    print('PERMISSION_PLAN_OK', len(checks), 'checks per existing user')
    if action == 'preview':
        return
    api = session.client('redshift-data')
    sid = api.execute_statement(**conn, Sql=sql)['Id']
    db.wait(api, sid)
    page = api.get_statement_result(Id=sid)
    require(not page.get('NextToken'), 'Incomplete results')
    report(users, checks, page['Records'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview', 'audit'])
    args = parser.parse_args()
    import boto3
    run(boto3.Session(region_name=REGION), args.action)
