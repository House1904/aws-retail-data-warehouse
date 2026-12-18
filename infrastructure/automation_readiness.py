"""Read-only audit of the paused workshop. A pass never enables live dispatch."""
import argparse
import json
from . import dispatcher_finish as dispatcher, workflow_commit as workflow
from .sqs_replay_probe import snapshot, pre
from redshift.reconcile_b001 import require

ACCOUNT, REGION = pre.r.ACCOUNT, pre.r.REGION
STACK = dispatcher.STACK
MAIN = 'ws-retail-workflow'
FN = f'arn:aws:lambda:{REGION}:{ACCOUNT}:function:{STACK}'
TABLE = 'ws-retail-control'
ROLE = f'arn:aws:iam::{ACCOUNT}:role/'
QUEUE = f'arn:aws:sqs:{REGION}:{ACCOUNT}:ws-retail-'
ENV = dict(TABLE=TABLE, RAW_BUCKET=pre.RAW, MODE='PAUSED')


def plan():
    doc = dispatcher.local()
    props = doc['Resources']['Dispatcher']['Properties']
    require(props['Environment']['Variables'] == {
        'TABLE': {'Ref': 'Control'}, 'MODE': 'PAUSED',
        'RAW_BUCKET': {'Fn::Sub': 'ws-retail-raw-${AWS::AccountId}'}},
        'Review dispatcher environment')
    flow = workflow.build.generate()
    require(flow == json.loads(workflow.build.PATH.read_text(encoding='utf8')),
            'Rebuild workflow_commit.json')
    print('AUTOMATION_READINESS_PLAN_OK READ_ONLY PAUSED DISABLED')
    return doc, flow


def template(cf, name, expected):
    stack = cf.describe_stacks(StackName=name)['Stacks'][0]
    require(stack['StackStatus'] in ('CREATE_COMPLETE', 'UPDATE_COMPLETE'), name+' unstable')
    raw = cf.get_template(StackName=name, TemplateStage='Original')['TemplateBody']
    require((json.loads(raw) if isinstance(raw, str) else raw) == expected, name+' template drift')


def role(cf, stack, logical):
    item = cf.describe_stack_resource(StackName=stack, LogicalResourceId=logical)
    return ROLE + item['StackResourceDetail']['PhysicalResourceId']


def runtime(cfg, sched, roles, env=ENV):
    target = sched['Target']
    require(cfg['State']=='Active' and cfg['LastUpdateStatus']=='Successful'
            and cfg['FunctionArn']==FN and cfg['Role']==roles['DispatcherRole']
            and cfg['Environment']['Variables']==env and cfg['Timeout']==30
            and cfg['Runtime']=='python3.13' and cfg['Handler']=='index.handler'
            and cfg['MemorySize']==256, 'Dispatcher configuration drift')
    require(sched['State']=='DISABLED' and sched['ScheduleExpression']=='rate(1 minute)'
            and sched['FlexibleTimeWindow']['Mode']=='OFF' and target['Arn']==FN
            and target['RoleArn']==roles['ScheduleRole']
            and json.loads(target['Input'])=={'action':'tick'}
            and target['RetryPolicy']['MaximumRetryAttempts']==0, 'Scheduler configuration drift')


def policy(iam, arn, extra=()):
    args = dict(RoleName=arn.split('/')[-1])
    inline = iam.list_role_policies(**args)
    attached = iam.list_attached_role_policies(**args)
    require(not inline.get('IsTruncated') and not attached.get('IsTruncated')
            and not attached['AttachedPolicies'] and inline['PolicyNames']==['DispatcherRoleAccess'],
            'Unexpected dispatcher policy inventory')
    doc = iam.get_role_policy(**args, PolicyName='DispatcherRoleAccess')['PolicyDocument']
    def many(x):
        return sorted(x if isinstance(x, list) else [x])
    def signature(stmt):
        require(set(stmt) <= {'Effect','Action','Resource','Condition','Sid'}
                and stmt['Effect']=='Allow', 'Review dispatcher policy fields')
        cond = stmt.get('Condition', {})
        keys = []
        enclosing = cond.get('StringEquals', {})
        if cond:
            keys = many(cond['ForAllValues:StringEquals']['dynamodb:LeadingKeys'])
            require(len(cond)==1+int(bool(enclosing)) and len(cond['ForAllValues:StringEquals'])==1, 'Review IAM conditions')
        return many(stmt['Action']), many(stmt['Resource']), keys, json.dumps(enclosing, sort_keys=True)
    table = [f'arn:aws:dynamodb:{REGION}:{ACCOUNT}:table/{TABLE}']
    expected = [
        (['dynamodb:DeleteItem','dynamodb:PutItem'], table, ['PROBE#LOCK']),
        (['dynamodb:GetItem'], table, ['LOCK#PIPELINE','STATE#PIPELINE']),
        (['s3:GetObject'], sorted(f'arn:aws:s3:::{pre.RAW}/{b}/manifest.json' for b in pre.EXPECTED), []),
        (['logs:CreateLogStream','logs:PutLogEvents'],
         [f'arn:aws:logs:{REGION}:{ACCOUNT}:log-group:/aws/lambda/{STACK}:*'], [])]
    expected = [(*entry, '{}') for entry in expected] + list(map(signature, extra))
    require(sorted(map(signature, doc['Statement']))==sorted(expected),
            'DispatcherRoleAccess differs from paused baseline')


def queues(sqs):
    for suffix, retention in [('manifests','604800'), ('manifest-dlq','1209600')]:
        url = sqs.get_queue_url(QueueName='ws-retail-'+suffix, QueueOwnerAWSAccountId=ACCOUNT)['QueueUrl']
        attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=[
            'QueueArn','MessageRetentionPeriod','SqsManagedSseEnabled','RedrivePolicy','VisibilityTimeout'])['Attributes']
        require(attrs['QueueArn']==QUEUE+suffix and attrs['MessageRetentionPeriod']==retention
                and attrs['SqsManagedSseEnabled']=='true', 'Queue drift '+suffix)
        if suffix=='manifests':
            redrive = json.loads(attrs['RedrivePolicy'])
            require(attrs['VisibilityTimeout']=='300' and str(redrive['maxReceiveCount'])=='5'
                    and redrive['deadLetterTargetArn']==QUEUE+'manifest-dlq', 'Redrive or visibility drift')
        else:
            require(not attrs.get('RedrivePolicy'), 'Unexpected DLQ redrive')


def audit(session):
    doc, flow = plan()
    check(session, doc, flow)
    print('LIVE_BLOCKED MODE=PAUSED schedule=DISABLED ready=0')
    print('MISSING_ENV ACCOUNT QUEUE_URL WORKFLOW_ARN')
    print('MISSING_DISPATCH_GRANTS SQS receive/delete, S3 version read, pipeline writes, SFN start/describe')
    print('AUTOMATION_READINESS_AUDIT_OK READ_ONLY LIVE_BLOCKED')


def check(session, doc, flow, env=ENV, extra=()):
    before = snapshot(session)
    cf = session.client('cloudformation')
    template(cf, STACK, doc)
    template(cf, MAIN, flow)
    roles = {k: role(cf, STACK, k) for k in ('DispatcherRole','ScheduleRole')}
    runtime(session.client('lambda').get_function_configuration(FunctionName=STACK),
            session.client('scheduler').get_schedule(Name=STACK), roles, env)
    policy(session.client('iam'), roles['DispatcherRole'], extra)
    print('PAUSED_DISPATCHER_CONFIG_AND_POLICY_OK')
    queues(session.client('sqs'))
    print('QUEUE_CONFIG_OK visibility=300 maxReceiveCount=5')
    sf = session.client('stepfunctions')
    machine = sf.describe_state_machine(stateMachineArn=workflow.ARN)
    require(machine['roleArn']==role(cf, MAIN, 'WorkflowRole') and machine['status']=='ACTIVE'
            and machine['type']=='STANDARD', 'Workflow role or state drift')
    live = json.loads(machine['definition'])
    require(live==json.loads(workflow.stage.call.w.resolved(flow, live)), 'Workflow definition drift')
    print('COMMIT_WORKFLOW_DEFINITION_OK')
    require(snapshot(session)==before, 'Ledger changed during audit')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['plan','audit'])
    if parser.parse_args().action=='plan':
        plan()
    else:
        import boto3
        audit(boto3.Session(region_name=REGION))
