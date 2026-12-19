"""Inspect the fixed demo and validate exact S3 inputs for the analytics layer."""
import argparse
import hashlib
import json
import re
from infrastructure import activation_gate, dispatch_preflight as pre, manifest_history
from infrastructure.build_staging import COUNTS
from redshift import etl_b002, etl_b003, etl_b004
from redshift.reconcile_b001 import ACCOUNT, REGION, APPROVED, require
from redshift.warehouse_commit import NAMES

BUCKET = 'ws-retail-validated-' + ACCOUNT
HISTORY = {'B002': etl_b002.EXEC, 'B003': etl_b003.EXEC, 'B004': etl_b004.EXEC}


def plan():
    require(set(APPROVED) == set(pre.EXPECTED) == set(COUNTS) | {'B005'}
            and set(NAMES) == set(COUNTS), 'Review demo scope')
    require(sum(len(c) for c in COUNTS.values()) == 24 and
            sum(sum(c.values()) for c in COUNTS.values()) == 260148,
            'Review source counts')
    print('CATALOG_SOURCES_PLAN_OK 11 tables 24 files 260148 rows READ_ONLY')


def read(s3, key, limit):
    obj = s3.get_object(Bucket=BUCKET, Key=key, ExpectedBucketOwner=ACCOUNT)
    body = obj['Body']
    try:
        require(0 < obj['ContentLength'] <= limit, 'Check size '+key)
        data = body.read(limit + 1)
        require(len(data) == obj['ContentLength'], 'Short read '+key)
        return data
    finally:
        body.close()


def check_report(report, batch, run, item):
    require(item['state'] == 'COMMITTED' and report['state'] == 'VALIDATED'
            and report['batch_id'] == batch and report['run'] == run
            and report['sha256'] == item['sha256'] == APPROVED[batch]
            and item.get('manifest_version') not in (None, '', 'null')
            and report['manifest_version'] == item['manifest_version']
            and report['errors'] == [], 'Review report or ledger '+batch)
    counts = COUNTS[batch]
    require(report['rows'] == sum(counts.values()) and
            sorted(f['table'] for f in report['files']) == sorted(counts), 'Bad inventory '+batch)
    for f in report['files']:
        table = f['table']
        key = f'tables/{table}/batch_partition={batch}/run={run}/part-00000.parquet'
        require(f['key'] == key and f['rows'] == counts[table] and
                8 <= f['bytes'] <= 16777216, 'Bad file entry '+key)


def check_partition(s3, f):
    key = f['key']
    prefix = key.rsplit('/', 1)[0] + '/'
    page = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, MaxKeys=2,
                              ExpectedBucketOwner=ACCOUNT)
    require(not page.get('IsTruncated') and
            [o['Key'] for o in page.get('Contents', [])] == [key], 'Unexpected objects '+prefix)
    data = read(s3, key, f['bytes'])
    require(len(data) == f['bytes'] and data[:4] == data[-4:] == b'PAR1'
            and hashlib.sha256(data).hexdigest() == f['sha256'], 'Bad Parquet '+key)


def audit(session):
    activation_gate.audit(session)
    row = pre.controls(session)
    sf = session.client('stepfunctions')
    s3 = session.client('s3')
    runs = {'B001': manifest_history.RUN}
    for batch, arn in HISTORY.items():
        execution = sf.describe_execution(executionArn=arn)
        require(execution['status'] == 'SUCCEEDED', 'Review execution '+batch)
        runs[batch] = json.loads(execution['output'])['etl']['run']
    for batch, run in runs.items():
        require(re.fullmatch(r'[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}', run), 'Invalid run')
        report = json.loads(read(s3, f'reports/{batch}/{run}.json', 65536))
        check_report(report, batch, run, row['batches'][batch])
        for f in report['files']:
            check_partition(s3, f)
        print('SOURCE_OK', batch, run, len(report['files']), report['rows'])
    pre.check(session)
    require(pre.controls(session) == row, 'Ledger changed')
    print('CATALOG_SOURCES_AUDIT_OK 24 files 260148 reported rows B005_EXCLUDED NO_SQL')
    return runs


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['plan', 'audit'])
    args = parser.parse_args()
    plan()
    if args.action == 'audit':
        import boto3
        audit(boto3.Session(region_name=REGION))
