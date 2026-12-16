"""Manual read-only B001 workflow checks. Run in Singapore CloudShell."""
import json
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def run():
    import boto3
    session = boto3.Session(region_name='ap-southeast-1')
    account = session.client('sts').get_caller_identity()['Account']
    bucket = 'ws-retail-raw-' + account
    key = 'B001/manifest.json'
    version = session.client('s3').head_object(Bucket=bucket, Key=key).get('VersionId')
    if not version or version == 'null':
        raise RuntimeError('Expected a versioned B001 manifest')
    outputs = session.client('cloudformation').describe_stacks(
        StackName='ws-retail-workflow')['Stacks'][0]['Outputs']
    arn = next(x['OutputValue'] for x in outputs if x['OutputKey'] == 'WorkflowArn')
    ref = json.loads((ROOT/'tests/batch-reference.json').read_text())['batches'][0]
    event = dict(batch_id='B001', sequence_no=1, key=key, bucket=bucket,
                 version_id=version, expected_sha256=ref['manifest_sha256'])
    sf = session.client('stepfunctions')
    for negative in (False, True):
        payload = dict(event, expected_sha256='0'*64) if negative else event
        execution = sf.start_execution(stateMachineArn=arn, input=json.dumps(payload))['executionArn']
        print('Negative' if negative else 'B001', execution, flush=True)
        deadline = time.monotonic() + 320
        while True:
            result = sf.describe_execution(executionArn=execution)
            if result['status'] != 'RUNNING':
                break
            if time.monotonic() > deadline:
                raise TimeoutError(execution)
            time.sleep(3)
        if negative:
            if (result['status'], result.get('error'), result.get('cause')) != (
                    'FAILED', 'ManifestRejected', 'INPUT_HASH'):
                raise RuntimeError((result['status'], result.get('error'), result.get('cause')))
            print('EXPECTED_REJECTION INPUT_HASH')
        else:
            if result['status'] != 'SUCCEEDED':
                raise RuntimeError((result['status'], result.get('error'), result.get('cause')))
            validation = json.loads(result['output'])['validation']
            if (validation['state'], validation['batch_id'], validation['file_count'],
                validation['source_rows'], validation['manifest_version'], validation['manifest_sha256']) != (
                    'VALIDATED','B001',11,176124,version,event['expected_sha256']):
                raise RuntimeError('Unexpected validation output')
            print('VALIDATED B001 11 files, 176124 declared rows')
    print('WORKFLOW_PROBE_OK')


if __name__ == '__main__':
    run()
