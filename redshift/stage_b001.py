"""Load just the initial workshop snapshot. Preview reads S3 only."""
import argparse
import hashlib
import json
import re
from decimal import Decimal
from pathlib import Path

if __package__:
    from . import setup_schema as db
else:
    import setup_schema as db

ROOT = Path(__file__).resolve().parents[1]
REF = json.loads((ROOT/'tests/batch-reference.json').read_text())['batches'][0]
TABLES = sorted(json.loads((ROOT/'producer/contract.json').read_text())['profiles']['initial'])


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def prepare(read, bucket, run):
    check(re.fullmatch(r'[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}', run), 'Expected workflow UUID')
    check(re.fullmatch(r'ws-retail-validated-[0-9]{12}', bucket), 'Bad bucket')
    report = json.loads(read(bucket, f'reports/B001/{run}.json'))
    check(report['batch_id'] == 'B001' and report['run'] == run and report['state'] == 'VALIDATED'
          and report['errors'] == [] and report['rows'] == REF['rows']
          and report['sha256'] == REF['manifest_sha256'], 'Unapproved report')
    version = report['manifest_version']
    check(version and version != 'null', 'Missing manifest version')
    source = read(bucket.replace('-validated-', '-raw-'), 'B001/manifest.json', version)
    check(digest(source) == REF['manifest_sha256'], 'Raw manifest changed')
    counts = {x['key']: x['rows'] for x in json.loads(source)['files']}
    files = report['files']
    check(sorted(x['table'] for x in files) == TABLES and len(TABLES) == 11, 'Wrong table set')
    manifests = {}
    for f in files:
        t = f['table']
        key = f'tables/{t}/batch_partition=B001/run={run}/part-00000.parquet'
        check(f['key'] == key and counts[f'B001/{t}.csv'] == f['rows'], 'Wrong run or rows: '+t)
        data = read(bucket, key)
        check(len(data) == f['bytes'] and digest(data) == f['sha256']
              and data.startswith(b'PAR1') and data.endswith(b'PAR1'), 'Invalid file: '+t)
        entry = dict(url=f's3://{bucket}/{key}', mandatory=True, meta=dict(content_length=len(data)))
        body = json.dumps(dict(entries=[entry]), sort_keys=True).encode()
        path = f'tables/_copy/B001/{run}/{t}-{digest(body)}.json'
        manifests[t] = (path, body)
    return {t:counts[f'B001/{t}.csv'] for t in TABLES}, manifests


def stats():
    parts = [f"SELECT '{t}' AS label, COUNT(*) AS n FROM stg.{t} WHERE batch_id='B001'" for t in TABLES]
    parts += ["SELECT 'audit_rows', COUNT(*) FROM audit.batch_commit",
              "SELECT 'units', COALESCE(SUM(quantity),0) FROM stg.sales_detail WHERE batch_id='B001'",
              """SELECT 'cents', CAST(COALESCE(SUM(d.quantity*p.price),0)*100 AS BIGINT)
                 FROM stg.sales_detail d JOIN stg.product p
                 ON d.product_id=p.product_id AND d.batch_id=p.batch_id WHERE d.batch_id='B001'"""]
    return ' UNION ALL '.join(parts)


def target(counts):
    return dict(counts, audit_rows=0, units=REF['quantity'], cents=int(Decimal(REF['revenue'])*100))


def guard(expected):
    # NULL violates NOT NULL and rolls back the whole Data API batch on mismatch.
    cases = ' '.join(f"WHEN '{k}' THEN {v}" for k,v in expected.items())
    return ("INSERT INTO ws_b001_guard SELECT CASE WHEN n = CASE label "+cases+
            " END THEN 1 ELSE NULL END FROM ("+stats()+") AS measured")


def statements(bucket, counts, manifests):
    locks = ', '.join(['audit.batch_commit']+['stg.'+t for t in TABLES])
    wanted = target(counts)
    sql = ['LOCK TABLE '+locks, 'CREATE TEMP TABLE ws_b001_guard (ok INTEGER NOT NULL)',
           guard(dict.fromkeys(wanted, 0))]
    for t in TABLES:
        sql.append(f"COPY stg.{t} FROM 's3://{bucket}/{manifests[t][0]}' IAM_ROLE default FORMAT AS PARQUET MANIFEST")
    return sql+[guard(wanted)]


def measure(api, conn):
    sid = api.execute_statement(**conn, Sql=stats())['Id']
    db.wait(api, sid)
    return {k['stringValue']: v['longValue'] for k,v in api.get_statement_result(Id=sid)['Records']}


def load(action, api, conn, s3, bucket, counts, manifests):
    wanted = target(counts)
    if action == 'apply':
        before = measure(api, conn)
        check(before == dict.fromkeys(wanted, 0), 'Already staged, partial data or audit exists. Use verify.')
        for key, body in manifests.values():
            try:
                s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType='application/json',
                              IfNoneMatch='*')
            except s3.exceptions.ClientError as exc:
                if exc.response['ResponseMetadata']['HTTPStatusCode'] != 412:
                    raise
                with s3.get_object(Bucket=bucket, Key=key)['Body'] as stream:
                    check(stream.read() == body, 'Manifest conflict')
        sid = api.batch_execute_statement(**conn, Sqls=statements(bucket, counts, manifests),
                                          StatementName='ws-stage-b001')['Id']
        db.wait(api, sid)
        print('COPY_FINISHED')
    actual = measure(api, conn)
    check(actual == wanted, f'Expected {wanted}, observed {actual}')
    print('STAGING_B001_OK', sum(counts.values()), 'rows,', actual['units'], 'units,',
          Decimal(actual['cents'])/100, 'revenue')


def main():
    import boto3
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview','apply','verify'])
    parser.add_argument('--run', required=True)
    args = parser.parse_args()
    session = boto3.Session(region_name='ap-southeast-1')
    bucket = 'ws-retail-validated-'+session.client('sts').get_caller_identity()['Account']
    s3 = session.client('s3')

    def read(bucket, key, version=None):
        extra = {'VersionId':version} if version else {}
        with s3.get_object(Bucket=bucket, Key=key, **extra)['Body'] as body:
            return body.read()

    counts, manifests = prepare(read, bucket, args.run)
    for t,n in counts.items():
        print(t,n)
    print('STAGING_PLAN_OK', args.run, len(counts), 'files,', sum(counts.values()), 'rows')
    if args.action != 'preview':
        conn = db.connection(session.client('redshift-serverless'))
        load(args.action, session.client('redshift-data'), conn, s3, bucket, counts, manifests)


if __name__ == '__main__':
    main()
