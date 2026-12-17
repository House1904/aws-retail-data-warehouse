"""Read-only snapshot of the completed five-batch workshop, not a live consumer."""
import argparse
import json
from lambdas.dispatch_gate import classify
from lambdas.validator import fetch
from redshift import reconcile_b001 as r
from redshift.reconcile_b001 import require
from redshift.reconcile_b002 import controls

RAW = 'ws-retail-raw-'+r.ACCOUNT
COUNTERS = ['ApproximateNumberOfMessages','ApproximateNumberOfMessagesNotVisible',
            'ApproximateNumberOfMessagesDelayed']
EXPECTED = dict(B001='REPLAY',B002='REPLAY',B003='REPLAY',B004='REPLAY',B005='QUARANTINED')


def check(session):
    require(session.region_name==r.REGION and
            session.client('sts').get_caller_identity()['Account']==r.ACCOUNT,'Wrong account or region')
    row = controls(session)
    require(row and row.get('pk')==r.KEY and row.get('rev')==5 and row.get('committed')==4
            and set(row['batches'])==set(EXPECTED),'Expected completed demo ledger')
    last = row['batches']['B005']
    require(last.get('error_count')==5 and last.get('manifest_version') and last.get('run')
            and last.get('report_bucket')=='ws-retail-quarantine-'+r.ACCOUNT
            and last.get('report_key')==f"reports/B005/{last['run']}.json",'Missing B005 evidence')
    sqs = session.client('sqs')
    for name in ('ws-retail-manifests','ws-retail-manifest-dlq'):
        url = sqs.get_queue_url(QueueName=name,QueueOwnerAWSAccountId=r.ACCOUNT)['QueueUrl']
        attrs = sqs.get_queue_attributes(QueueUrl=url,AttributeNames=COUNTERS)['Attributes']
        require(all(attrs.get(k)=='0' for k in COUNTERS),'Check queue '+name)
    print('PAUSED_QUEUE_CHECK_OK')
    sf = session.client('stepfunctions')
    arn = f'arn:aws:states:{r.REGION}:{r.ACCOUNT}:stateMachine:ws-retail-workflow'
    workflow = sf.describe_state_machine(stateMachineArn=arn)
    require(workflow['status']=='ACTIVE' and workflow['type']=='STANDARD','Check workflow')
    states = json.loads(workflow['definition'])['States']
    for branch in ('ETLPassed','Quarantined'):
        require(states[branch]['Type']=='Succeed','Review changed workflow')
    require(not sf.list_executions(stateMachineArn=arn,statusFilter='RUNNING',maxResults=1)['executions'],
            'Execution in progress')
    s3 = session.client('s3')
    for batch,expected in EXPECTED.items():
        blob,version = fetch(s3,RAW,batch+'/manifest.json',32768)
        result = classify(row,r.APPROVED,batch,version,blob)
        require(result==expected,batch+' unexpected decision '+result)
        print(batch,result)
    require(controls(session)==row,'Control state changed')
    print('DISPATCH_PREFLIGHT_OK 0 READY')


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['check'])
    parser.parse_args()
    import boto3
    check(boto3.Session(region_name=r.REGION))
