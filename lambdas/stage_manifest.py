"""Appended to the quality reader by build_staging. Only fixed workshop batches."""
import hashlib
import json
import re
import os


def stage_plan(report, expected, account):
    batch, run = report['batch_id'], report['run']
    check(batch in expected and re.fullmatch(r'[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}', run))
    sha, counts = expected[batch]
    check(report['sha256'] == sha and report['state'] == 'VALIDATED' and report['errors'] == [])
    check(report['rows'] == sum(counts.values()) and sorted(f['table'] for f in report['files']) == sorted(counts))
    bucket = 'ws-retail-validated-'+account
    plan = []
    for f in sorted(report['files'], key=lambda item: item['table']):
        t = f['table']
        key = f'tables/{t}/batch_partition={batch}/run={run}/part-00000.parquet'
        check(f['key'] == key and type(f['rows']) is int and f['rows'] == counts[t])
        check(type(f['bytes']) is int and 8 <= f['bytes'] <= 16777216)
        entry = dict(url=f's3://{bucket}/{key}', mandatory=True, meta=dict(content_length=f['bytes']))
        body = json.dumps(dict(entries=[entry]), sort_keys=True).encode()
        digest = hashlib.sha256(body).hexdigest()
        plan.append((f, f'tables/_copy/{batch}/{run}/{t}-{digest}.json', body, digest))
    return plan


def prepare_stage(event, s3, account, expected):
    validation, run = event['validation'], event['run']
    batch = validation['batch_id']
    check(batch in expected and validation['manifest_sha256'] == expected[batch][0])
    replay = event['execution'] == 'stage-replay-b004-v1'
    if replay:
        check(batch == 'B004' and run == 'b2b0e8b2-c0c6-45be-a8e1-f5869daa4e40')
    quality = read_report(event, s3, account)
    check(quality['state'] == 'VALIDATED')
    bucket = quality['report_bucket']
    with s3.get_object(Bucket=bucket, Key=quality['report_key'])['Body'] as stream:
        report = json.loads(stream.read(65537))
    check(report['batch_id'] == batch and report['run'] == run
          and report['manifest_version'] == validation['manifest_version'])
    plan = stage_plan(report, expected, account)
    for f, _, _, _ in plan:
        with s3.get_object(Bucket=bucket, Key=f['key'])['Body'] as stream:
            data = stream.read(f['bytes']+1)
        check(len(data) == f['bytes'] and data[:4] == data[-4:] == b'PAR1'
              and hashlib.sha256(data).hexdigest() == f['sha256'])
    for _, key, body, _ in plan:
        if replay:
            with s3.get_object(Bucket=bucket, Key=key)['Body'] as stream:
                check(stream.read(len(body)+1) == body)
            continue
        try:
            s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType='application/json', IfNoneMatch='*')
        except Exception as exc:
            if getattr(exc, 'response', {}).get('ResponseMetadata', {}).get('HTTPStatusCode') != 412:
                raise
            with s3.get_object(Bucket=bucket, Key=key)['Body'] as stream:
                check(stream.read(len(body)+1) == body)
    return dict(intent='verify' if replay else 'stage', batch=batch, run=run, sha=report['sha256'], hashes=''.join(item[3] for item in plan))


def staging_handler(event, context):
    if event.get('mode') != 'stage':
        return handler(event, context)
    import boto3
    return prepare_stage(event, boto3.client('s3'), os.environ['ACCOUNT_ID'], STAGE_EXPECTED)
