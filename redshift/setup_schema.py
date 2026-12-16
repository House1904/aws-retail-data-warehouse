"""WS 06.3. Preview locally, then apply or verify through the Redshift Data API."""
import argparse
import re
import time
from pathlib import Path

DDL = Path(__file__).with_name('01_schema.sql')
WG = 'ws-retail-wg'
NS = 'ws-retail-ns'
DB = 'retail'
SQL = """SELECT c.table_schema, c.table_name, c.column_name
FROM information_schema.columns c
JOIN information_schema.tables t ON t.table_schema=c.table_schema
 AND t.table_name=c.table_name AND t.table_catalog=c.table_catalog
WHERE c.table_schema IN ('stg','dw','audit') AND t.table_type='BASE TABLE'
ORDER BY c.table_schema, c.table_name, c.ordinal_position"""


def plan(text):
    # Deliberately restricted to this repository's simple CREATE statements.
    text = re.sub(r'(?m)^\s*--[^\n]*', '', text)
    statements = [s.strip() for s in text.split(';') if s.strip()]
    if statements[:3] != ['CREATE SCHEMA IF NOT EXISTS '+s for s in ('stg','dw','audit')]:
        raise ValueError('Unexpected schemas')
    expected = {}
    for statement in statements[3:]:
        match = re.fullmatch(r'CREATE TABLE IF NOT EXISTS ((?:stg|dw|audit)\.\w+) \(\n(.+)\n\) DISTSTYLE AUTO', statement, re.S)
        if not match or match[1] in expected:
            raise ValueError('Expected a unique CREATE TABLE statement')
        expected[match[1]] = [line.split()[0] for line in match[2].splitlines()]
    if [sum(t.startswith(p) for t in expected) for p in ('stg.', 'dw.dim_', 'dw.fact_', 'audit.')] != [11,10,4,1] or len(expected) != 26:
        raise ValueError('Unexpected table inventory')
    return statements, expected


def connection(rs):
    w = rs.get_workgroup(workgroupName=WG)['workgroup']
    n = rs.get_namespace(namespaceName=NS)['namespace']
    if (w['namespaceName'], w['status'], w['publiclyAccessible'], w['baseCapacity'],
        w['maxCapacity'], n['dbName'], n['status']) != (NS,'AVAILABLE',False,4,8,DB,'AVAILABLE'):
        raise RuntimeError('Check workgroup and namespace configuration')
    if not n.get('adminPasswordSecretArn'):
        raise RuntimeError('Missing managed admin secret')
    args = dict(resourceArn=w['workgroupArn'])
    while True:
        page = rs.list_usage_limits(**args)
        if any((x['usageType'], x['period'], x['amount'], x['breachAction']) ==
               ('serverless-compute','daily',4,'deactivate') for x in page['usageLimits']):
            break
        if not page.get('nextToken'):
            raise RuntimeError('Check daily compute limit before SQL')
        args['nextToken'] = page['nextToken']
    return dict(WorkgroupName=WG, Database=DB, SecretArn=n['adminPasswordSecretArn'])


def wait(api, sid):
    print('Statement ID', sid, flush=True)
    end = time.monotonic() + 600
    while True:
        desc = api.describe_statement(Id=sid)
        if desc['Status'] == 'FINISHED':
            return
        if desc['Status'] in ('ABORTED','FAILED'):
            for sub in desc.get('SubStatements', []):
                if sub.get('Error'):
                    print(sub['Id'], sub['Error'])
            raise RuntimeError(desc.get('Error') or desc['Status'])
        if time.monotonic() > end:
            raise TimeoutError('Check statement before retrying: '+sid)
        time.sleep(3)


def verify(api, conn, expected):
    sid = api.execute_statement(**conn, Sql=SQL)['Id']
    wait(api, sid)
    actual = {}
    for page in api.get_paginator('get_statement_result').paginate(Id=sid):
        for row in page['Records']:
            schema, table, col = [v['stringValue'] for v in row]
            actual.setdefault(schema+'.'+table, []).append(col)
    mismatch = sorted(k for k in expected if expected[k] != actual.get(k))
    if mismatch:
        raise RuntimeError('Missing table or incorrect column names/order: '+', '.join(mismatch))
    if actual.keys() - expected.keys():
        print('Other tables:', sorted(actual.keys() - expected.keys()))
    print('SCHEMA_OK', len(expected), 'tables,', sum(map(len, expected.values())), 'columns')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview','apply','verify'])
    action = parser.parse_args().action
    sqls, expected = plan(DDL.read_text(encoding='utf-8-sig'))
    print('DDL:', len(sqls), 'statements,', len(expected), 'tables')
    if action == 'preview':
        print('LOCAL_PREVIEW_OK')
        return
    import boto3
    session = boto3.Session(region_name='ap-southeast-1')
    conn = connection(session.client('redshift-serverless'))
    api = session.client('redshift-data')
    if action == 'apply':
        sid = api.batch_execute_statement(**conn, Sqls=sqls, StatementName='ws-schema-063')['Id']
        wait(api, sid)
        print('DDL_FINISHED')
    verify(api, conn, expected)


if __name__ == '__main__':
    main()
