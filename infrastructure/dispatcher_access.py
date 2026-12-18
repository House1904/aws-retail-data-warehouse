"""Prepare the main dispatcher bindings. Nothing in this CLI deploys or invokes."""
import argparse
import json
from pathlib import Path
from . import automation_readiness as a
from redshift.reconcile_b001 import require

PATH = Path(__file__).with_suffix('.json')
URL = f'https://sqs.{a.REGION}.amazonaws.com/{a.ACCOUNT}/ws-retail-manifests'
ENV = dict(a.ENV, ACCOUNT=a.ACCOUNT, QUEUE_URL=URL, WORKFLOW_ARN=a.workflow.ARN)


def grants():
    table = f'arn:aws:dynamodb:{a.REGION}:{a.ACCOUNT}:table/{a.TABLE}'
    def allow(actions, resources, **condition):
        stmt = dict(Effect='Allow', Action=actions, Resource=resources)
        if condition:
            stmt['Condition'] = condition
        return stmt

    def write(key, actions, transaction=False):
        cond = {'ForAllValues:StringEquals': {'dynamodb:LeadingKeys': [key]}}
        if transaction:
            cond['StringEquals'] = {'dynamodb:EnclosingOperation': 'TransactWriteItems'}
        return allow(['dynamodb:'+op+'Item' for op in actions], table, **cond)

    approved = a.pre.r.APPROVED
    require(set(approved)==set(a.pre.EXPECTED), 'Review batch scope')
    prefix = a.workflow.ARN.replace(':stateMachine:', ':execution:')
    return [
        write('LOCK#PIPELINE', ['Put','Update','Delete']),
        write('STATE#PIPELINE', ['Put','Update'], True),
        allow(['sqs:ReceiveMessage','sqs:DeleteMessage'], a.QUEUE+'manifests'),
        allow(['s3:GetObjectVersion'], [
            f'arn:aws:s3:::{a.pre.RAW}/{batch}/manifest.json' for batch in sorted(approved)]),
        allow(['states:StartExecution'], a.workflow.ARN),
        allow(['states:DescribeExecution'], [
            f'{prefix}:ws-{batch}-{approved[batch]}' for batch in sorted(approved)])]


def generate():
    doc = a.dispatcher.local()
    resources = doc['Resources']
    props = resources['Dispatcher']['Properties']
    props['Environment']['Variables'].update(
        ACCOUNT={'Ref':'AWS::AccountId'}, QUEUE_URL=URL, WORKFLOW_ARN=a.workflow.ARN)
    policies = resources['DispatcherRole']['Properties']['Policies']
    policies[0]['PolicyDocument']['Statement'].extend(grants())
    return doc


def plan():
    doc = generate()
    require(len(PATH.read_bytes())<=51200 and json.loads(PATH.read_text(encoding='utf8'))==doc,
            'Review dispatcher_access.json')
    print('DISPATCH_ACCESS_PLAN_OK PAUSED DISABLED 3 bindings 6 grants')
    return doc


def run(action, session=None):
    require(action in ('plan','preview','verify'), 'Unsupported action')
    doc = plan()
    if action=='plan':
        return
    if action=='preview':
        a.audit(session)
        print('DISPATCH_ACCESS_PREVIEW_OK UPDATE_REQUIRED')
        return
    _, flow = a.plan()
    a.check(session, doc, flow, ENV, grants())
    print('DISPATCH_ACCESS_VERIFY_OK PAUSED DISABLED 0 READY')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','verify'])
    mode = parser.parse_args().action
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=a.REGION)
    run(mode, aws)
