"""Phase 10.9. Bootstrap an invoker-only Redshift CALL probe, with no table grants."""
import argparse
import json
import re

from infrastructure import redshift_permissions as p, workflow_identity as w
from redshift.reconcile_b001 import REGION, require

SCHEMA = 'ws_etl'
PROC = SCHEMA + '.sp_access_probe'
EXISTS = "SELECT COUNT(*) FROM pg_namespace WHERE nspname = 'ws_etl'"


def plan(user):
    require(re.fullmatch(r'IAMR:ws-retail-workflow-WorkflowRole-[A-Za-z0-9]+', user),
            'Unexpected workflow principal')
    target = '"' + user + '"'
    body = f"""BEGIN
    IF current_user <> '{user}' OR current_database() <> 'retail' THEN
        RAISE EXCEPTION 'Unexpected workflow caller or database';
    END IF;
END;"""
    create = [
        'CREATE SCHEMA ws_etl',
        'REVOKE ALL ON SCHEMA ws_etl FROM PUBLIC',
        f'CREATE PROCEDURE {PROC}() AS $$\n{body}\n$$ LANGUAGE plpgsql SECURITY INVOKER',
        f'REVOKE EXECUTE ON PROCEDURE {PROC}() FROM PUBLIC',
        'GRANT USAGE ON SCHEMA ws_etl TO '+target,
        f'GRANT EXECUTE ON PROCEDURE {PROC}() TO '+target,
    ]
    probe = [f"SET LOCAL SESSION AUTHORIZATION '{user}'", f'CALL {PROC}()']
    return create, probe, body


def read(api, conn, sql):
    result = api.execute_statement(**conn, Sql=sql)
    sid = result['Id']
    p.db.wait(api, sid)
    page = api.get_statement_result(Id=sid)
    require(not page.get('NextToken'), 'Unexpected extra catalog page')
    return page['Records']


def baseline(api, conn, users):
    checks = p.inventory()
    rows = read(api, conn, p.query(users, checks))
    p.report(users, checks, rows)
    require(len(rows) == 2, 'Both DB users must exist')


def verify(api, conn, users, body):
    rows = read(api, conn, """SELECT CAST(f.prosrc AS VARCHAR(2048)), f.prosecdef, f.pronargs
FROM pg_proc_info f JOIN pg_namespace n ON n.oid = f.pronamespace
WHERE n.nspname = 'ws_etl' AND f.proname = 'sp_access_probe' AND f.prokind = 'p'""")
    require(len(rows) == 1 and rows[0][0]['stringValue'].strip() == body
            and not p.flag(rows[0][1]) and rows[0][2].get('longValue') == 0,
            'Review procedure definition or overloads')
    sql = p.query(users, [('schema', SCHEMA, 'USAGE'), ('schema', SCHEMA, 'CREATE')])
    rows = read(api, conn, sql)
    actual = {row[0]['stringValue']: tuple(p.flag(x) for x in row[1:]) for row in rows}
    require(actual == {users[p.MAIN]: (False, True, False), users[p.CHECK]: (False, False, False)},
            'Unexpected schema access')


def run(session, action):
    require(action in ('preview', 'apply', 'verify'), 'Invalid action')
    p.dispatch_preflight.check(session)
    sf = session.client('stepfunctions')
    users = p.targets(sf)
    result = sf.describe_execution(executionArn=w.EXECUTION)
    require(result['status'] == 'SUCCEEDED' and json.loads(result['input']) == json.loads(w.PAYLOAD),
            'Missing workflow identity proof')
    proof = json.loads(result['output'])
    require(proof.get('state') == 'REDSHIFT_CONNECTED' and proof.get('database') == p.db.DB
            and proof.get('db_user') == users[p.MAIN] and proof.get('statement_id'),
            'Workflow identity changed')
    create, probe, body = plan(users[p.MAIN])
    conn = p.db.connection(session.client('redshift-serverless'))
    api = session.client('redshift-data')
    baseline(api, conn, users)
    exists = read(api, conn, EXISTS)[0][0]['longValue']
    if exists:
        verify(api, conn, users, body)
        print('EXISTING_PROBE_VERIFIED')
    else:
        require(action != 'verify', 'Missing ws_etl schema')
        print('PLAN_CREATE', SCHEMA, PROC)
        print(*create[-2:], sep='\n')
    if action == 'preview':
        print('PROCEDURE_ACCESS_PREVIEW_OK', 'VERIFY_ONLY' if exists else 'NEW_SCHEMA')
        return bool(exists)
    # Never replace or repair existing objects. A concurrent CREATE fails the batch.
    sqls = probe if exists else create + probe
    sid = api.batch_execute_statement(**conn, Sqls=sqls)['Id']
    p.db.wait(api, sid)
    print('WORKFLOW_DB_CALL_OK')
    if not exists:
        verify(api, conn, users, body)
        baseline(api, conn, users)
    print('PROCEDURE_ACCESS_OK')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview', 'apply', 'verify'])
    args = parser.parse_args()
    import boto3
    run(boto3.Session(region_name=REGION), args.action)
