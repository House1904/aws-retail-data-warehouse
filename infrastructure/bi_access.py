"""Phase 14D. Create a dedicated Redshift reader for the retail sales view."""
import argparse
import getpass
import hashlib
import re
import secrets
import sys
import time
import warnings

from infrastructure import bi_network, bi_readiness
from redshift import setup_schema as db
from redshift.reconcile_b001 import REGION, paused, require

VIEW = 'ws_bi.sales_v1'
READER = 'ws_bi_reader'
EXPECTED = (64741, 21646, 129270, 802870630, 0)
NAMES = """SELECT
 (SELECT COUNT(*) FROM pg_namespace WHERE nspname='ws_bi'),
 (SELECT COUNT(*) FROM pg_user WHERE usename='ws_bi_reader')"""
USAGE = 'GRANT USAGE ON SCHEMA dw TO ws_bi_reader'
ACCESS = """SELECT NOT usesuper AND NOT usecreatedb,
 has_schema_privilege('ws_bi_reader','ws_bi','usage'),
 NOT has_schema_privilege('ws_bi_reader','ws_bi','create'),
 has_table_privilege('ws_bi_reader','ws_bi.sales_v1','select'),
 has_schema_privilege('ws_bi_reader','dw','usage'),
 NOT has_schema_privilege('ws_bi_reader','stg','usage'),
 NOT has_schema_privilege('ws_bi_reader','audit','usage'),
 NOT has_schema_privilege('ws_bi_reader','dw','create'),
 {checks}
 FROM pg_user WHERE usename='ws_bi_reader'"""


def access_flags(api, conn):
    _, tables = db.plan(db.DDL.read_text(encoding='utf8'))
    checks = ["NOT has_table_privilege('ws_bi_reader','%s','select')" % name
              for name in tables if name.startswith('dw.')]
    flags = row(api, conn, ACCESS.format(checks=', '.join(checks)))
    require(len(flags) == 8 + len(checks) and len(checks) == 14 and
            all(x is True for x in flags[:4] + flags[5:]) and
            type(flags[4]) is bool, 'Review BI privileges before proceeding')
    return flags[4]


def plan():
    bi_readiness.plan()
    sql = db.DDL.with_name('bi_sales.sql').read_text(encoding='utf8').strip()
    require(hashlib.sha256((sql+'\n').encode()).hexdigest() ==
            '0c582b3f785ff870f177de06e8413476be554172117fa10b48211ffe415305c8',
            'Review changes to bi_sales.sql')
    print('BI_ACCESS_PLAN_OK', VIEW, READER, 'NO_AWS_SQL')
    return sql


def credential(password, salt):
    require(re.fullmatch('[A-Za-z0-9]{20,64}', password) and
            all(re.search(p, password) for p in ('[a-z]', '[A-Z]', '[0-9]')),
            'Use 20-64 random letters and digits with both cases and a digit')
    digest = hashlib.sha256(password.encode('ascii') + salt).hexdigest()
    return 'sha256|' + digest + '|' + salt.hex()


def prompt():
    require(sys.stdin.isatty(), 'Run interactively in CloudShell')
    with warnings.catch_warnings():
        warnings.simplefilter('error', getpass.GetPassWarning)
        password = getpass.getpass('New ws_bi_reader password: ')
        require(password == getpass.getpass('Confirm password: '), 'Mismatch')
    return credential(password, secrets.token_bytes(32))


def statements(sql, encoded):
    require(re.fullmatch(r'sha256[|][a-f0-9]{64}[|][a-f0-9]{64}', encoded),
            'Invalid credential format')
    return [
        'CREATE SCHEMA ws_bi',
        'REVOKE ALL ON SCHEMA ws_bi FROM PUBLIC',
        'CREATE VIEW '+VIEW+' AS '+sql,
        'REVOKE ALL ON TABLE '+VIEW+' FROM PUBLIC',
        "CREATE USER "+READER+" PASSWORD '"+encoded+"' NOCREATEDB NOCREATEUSER",
        'GRANT USAGE ON SCHEMA ws_bi TO '+READER,
        USAGE,
        'GRANT SELECT ON TABLE '+VIEW+' TO '+READER,
    ]


def install(api, conn, sql):
    commands = statements(sql, prompt())
    # Never echo SQL, service error bodies or verifier values.
    try:
        sid = api.batch_execute_statement(**conn, Sqls=commands)['Id']
        print('BI_INSTALL_ID', sid, flush=True)
        end = time.monotonic()+600
        while time.monotonic() < end:
            state = api.describe_statement(Id=sid)['Status']
            if state == 'FINISHED':
                return
            if state in ('FAILED', 'ABORTED'):
                break
            time.sleep(3)
    except Exception:
        raise RuntimeError('Check Data API status before retrying. Keep SQL private.') from None
    raise RuntimeError('Review install status before retrying: '+sid)


def row(api, conn, sql):
    sid = api.execute_statement(**conn, Sql=sql)['Id']
    db.wait(api, sid)
    result = api.get_statement_result(Id=sid)
    require(len(result['Records']) == 1 and not result.get('NextToken'), 'Expected one row')
    return tuple(next(iter(cell.values())) for cell in result['Records'][0])


def metrics(api, conn, source):
    values = row(api, conn, """SELECT COUNT(*), COUNT(DISTINCT sales_id),
        SUM(units), SUM(CAST(revenue*100 AS BIGINT)),
        SUM(CASE WHEN source_batch='B005' THEN 1 ELSE 0 END)
        FROM """+source)
    require(tuple(map(int, values)) == EXPECTED, 'Review BI sales totals')
    print('BI_TOTALS_OK rows bills units cents B005', *values)


def run(session, action, sql):
    require(action in ('preview', 'install', 'verify', 'repair'), 'Unknown operation')
    bi_network.run(session, 'verify')
    server = session.client('redshift-serverless')
    conn = db.connection(server)
    api = session.client('redshift-data')
    if action in ('preview', 'install'):
        require(row(api, conn, NAMES) == (0, 0), 'Name in use. Verify existing setup first.')
        metrics(api, conn, '('+sql+') AS retail_sales')
        if action == 'install':
            paused(session)
            install(api, conn, sql)
    if action != 'preview':
        allowed = access_flags(api, conn)
        changed = False
        if action == 'repair' and not allowed:
            paused(session)
            db.wait(api, api.execute_statement(**conn, Sql=USAGE)['Id'])
            changed = True
            allowed = access_flags(api, conn)
        require(allowed, 'Missing dw USAGE. Review and run repair.')
        print('BI_ACCESS_SCOPE_OK dw USAGE, no SELECT on 14 warehouse tables')
        metrics(api, conn, VIEW)
        endpoint = server.get_workgroup(workgroupName=db.WG)['workgroup']['endpoint']
        print('BI_ENDPOINT', endpoint['address'], endpoint['port'], db.DB, READER, VIEW)
    paused(session)
    status = 'CREATED' if action == 'install' else 'SELECT_ONLY'
    if action == 'repair':
        status = 'GRANTED_DW_USAGE' if changed else 'ALREADY_GRANTED'
    print('BI_ACCESS_'+action.upper()+'_OK', status)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['plan', 'preview', 'install', 'verify', 'repair'])
    mode = parser.parse_args().action
    query = plan()
    if mode != 'plan':
        import boto3
        run(boto3.Session(region_name=REGION), mode, query)
