"""Verify only the report produced for this workflow execution."""
import json
import os
import re


def check(ok):
    if not ok:
        raise ValueError('Invalid or ambiguous Glue report')


def read_report(event, s3, account):
    v, token = event['validation'], event['run']
    batch = v['batch_id']
    check(v['state'] == 'VALIDATED' and re.fullmatch(r'B00[1-5]', batch))
    check(re.fullmatch(r'[a-zA-Z0-9_-]{1,128}', token))
    key = f'reports/{batch}/{token}.json'
    matches = []
    for zone in ('validated', 'quarantine'):
        bucket = f'ws-retail-{zone}-{account}'
        page = s3.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)
        if any(obj['Key'] == key for obj in page.get('Contents', [])):
            matches.append((zone, bucket))
    check(len(matches) == 1)
    zone, bucket = matches[0]
    with s3.get_object(Bucket=bucket, Key=key)['Body'] as body:
        raw = body.read(65537)
    check(len(raw) <= 65536)
    report = json.loads(raw)
    check(report['run'] == token and report['batch_id'] == batch
          and report['sha256'] == v['manifest_sha256']
          and report['manifest_version'] == v['manifest_version']
          and report['rows'] == v['source_rows'])
    files, errors = report['files'], report['errors']
    check(isinstance(files, list) and isinstance(errors, list))
    if zone == 'quarantine':
        check(report['state'] == 'QUARANTINED' and errors and not files)
    else:
        check(report['state'] == 'VALIDATED' and not errors and len(files) == v['file_count'])
        check({batch+'/'+f['table']+'.csv' for f in files} == set(v['csv_versions']))
        for f in files:
            expected = f"tables/{f['table']}/batch_partition={batch}/run={token}/part-00000.parquet"
            check(f['key'] == expected and type(f['rows']) is int and f['rows'] >= 0
                  and f['bytes'] > 0 and re.fullmatch('[a-f0-9]{64}', f['sha256']))
        check(sum(f['rows'] for f in files) == report['rows'])
    return dict(state=report['state'], batch_id=batch, rows=report['rows'],
                file_count=len(files), error_count=len(errors), report_bucket=bucket,
                report_key=key, run=token)


def handler(event, context):
    import boto3
    return read_report(event, boto3.client('s3'), os.environ['ACCOUNT_ID'])
