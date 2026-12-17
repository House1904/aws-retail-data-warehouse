"""Rehearse the committed B004 COPY in session-local tables only."""
import argparse
import re

from infrastructure import dispatch_preflight, workflow_call
from redshift import stage_b004 as stage, reconcile_b005 as history, setup_schema as db
from redshift.reconcile_b001 import REGION, require

TABLES = ('customer', 'employee', 'product')


def sources(session, requested):
    sf = session.client('stepfunctions')
    workflow_call.status(sf)
    proof = sf.describe_execution(executionArn=workflow_call.EXECUTION)
    require(proof['status'] == 'SUCCEEDED', 'Finish Phase 10.10 first')
    s3 = session.client('s3')
    report = stage.etl.verify(s3, sf.describe_execution(executionArn=stage.etl.EXEC))
    require(report['run'] == requested, 'Wrong B004 run')
    raw, _ = stage.etl.fetch(s3, stage.etl.RAW, 'B004/manifest.json', 32768, report['manifest_version'])
    require(stage.digest(raw) == stage.etl.SHA, 'Raw manifest changed')
    plan = stage.manifests(report)
    for table in TABLES:
        key, expected = plan[table]
        require(stage.etl.validated_bytes(s3, key, 4096) == expected, 'COPY manifest mismatch '+table)
    return report


def statements(report):
    plan = stage.manifests(report)
    ddl, schema = db.plan(db.DDL.read_text(encoding='utf-8-sig'))
    sql = ['CREATE TEMP TABLE ws_copy_guard (ok INTEGER NOT NULL)']
    for table in TABLES:
        target = 'ws_copy_'+table
        source = 'stg.'+table
        cols = schema[source]
        require(all(re.fullmatch('[a-z_]+', col) for col in cols), 'Unexpected column')
        key = plan[table][0]
        prefix = 'CREATE TABLE IF NOT EXISTS '+source+' ('
        definition = next(d for d in ddl if d.startswith(prefix))
        columns = definition[len(prefix):-len(') DISTSTYLE AUTO')]
        sql.append(f'CREATE TEMP TABLE {target} ({columns}) DISTSTYLE EVEN')
        sql.append(f"COPY {target} FROM 's3://{stage.etl.VALID}/{key}' IAM_ROLE default FORMAT AS PARQUET MANIFEST")
        predicate = ' AND '.join(f'src.{col}=tmp.{col}' for col in cols)
        sql.append(f"""INSERT INTO ws_copy_guard
SELECT CASE WHEN (SELECT COUNT(*) FROM {target})=1
 AND (SELECT COUNT(*) FROM {source} WHERE batch_id='B004')=1
 AND (SELECT COUNT(*) FROM {target} tmp JOIN {source} src ON {predicate}
      WHERE src.batch_id='B004')=1 THEN 1 ELSE NULL END""")
    return sql


def run(session, action, requested):
    require(action in ('preview', 'probe'), 'Invalid action')
    require(re.fullmatch(stage.UUID, requested), 'Invalid run')
    dispatch_preflight.check(session)
    report = sources(session, requested)
    sql = statements(report)
    conn = db.connection(session.client('redshift-serverless'))
    print('COPY_PROBE_PLAN_OK', requested, len(sql), 'statements, 3 temporary targets')
    if action == 'preview':
        return
    api = session.client('redshift-data')
    history.verify_storage(api, conn)
    require(sources(session, requested) == report, 'B004 evidence changed')
    sid = api.batch_execute_statement(**conn, Sqls=sql, StatementName='ws-temp-copy-b004')['Id']
    db.wait(api, sid)
    print('B004_TEMP_COPY_MATCH 3 rows')
    history.verify_storage(api, conn)
    dispatch_preflight.check(session)
    print('COPY_PROBE_OK')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview', 'probe'])
    parser.add_argument('--run', required=True)
    args = parser.parse_args()
    import boto3
    run(boto3.Session(region_name=REGION), args.action, args.run)
