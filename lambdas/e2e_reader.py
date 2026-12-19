"""Read one isolated negative-case Glue report. Constants supplied by the builder."""
import json
import os
from uuid import UUID


def read(event, s3, bucket):
    run = event['run']
    v = event['validation']
    if (str(UUID(run)) != run or UUID(run).version != 4 or
            (v['state'],v['batch_id'],v['manifest_version'],v['manifest_sha256'],
             v['source_rows'],v['file_count']) != ('VALIDATED','B005',VERSION,SHA,7,5)):
        raise ValueError('Unexpected B005 validation')
    key = 'quarantine/reports/B005/'+run+'.json'
    obj = s3.get_object(Bucket=bucket,Key=key,ExpectedBucketOwner=ACCOUNT)
    with obj['Body'] as body:
        data = body.read(65537)
    expected = dict(batch_id='B005',run=run,manifest_version=VERSION,sha256=SHA,
                    state='QUARANTINED',rows=7,files=[],errors=ERRORS)
    if not (len(data)==obj['ContentLength']<=65536 and json.loads(data)==expected):
        raise ValueError('Unexpected B005 quarantine report')
    return dict(batch_id='B005',state='QUARANTINED',run=run,rows=7,file_count=0,
                error_count=5,report_bucket=bucket,report_key=key)


def handler(event,context):
    import boto3
    return read(event,boto3.client('s3'),os.environ['SCRATCH'])
