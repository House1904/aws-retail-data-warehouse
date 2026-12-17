"""Generate a standalone CloudFormation template from the validator and ASL."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def read(path):
    return (ROOT/path).read_text(encoding='utf-8')


PROBE = 'workflow-identity-v1'


CALL_NAME = 'workflow-call-v1'


COPY_NAME = 'workflow-temp-copy-v1'
COPY_RUN = 'b2b0e8b2-c0c6-45be-a8e1-f5869daa4e40'


def definition(include_call=True, include_copy=True):
    flow = json.loads(read('step-functions/validate.asl.json'))
    probe = json.loads(read('step-functions/redshift_check.asl.json'))
    states = flow['States']
    if set(states).intersection(probe['States']) or 'RouteIdentity' in states:
        raise ValueError('Duplicate state')
    states.update(probe['States'])
    states['RouteIdentity'] = dict(Type='Choice', Choices=[{
        'And': [
            {'Variable': '$$.Execution.Name', 'StringEquals': PROBE},
            {'Variable': '$.identity_probe', 'IsPresent': True},
            {'Variable': '$.identity_probe', 'BooleanEquals': True},
            {'Variable': '$.batch_id', 'IsPresent': False}
        ], 'Next': probe['StartAt']
    }], Default=flow['StartAt'])
    flow['StartAt'] = 'RouteIdentity'
    if include_call:
        call = json.loads(read('step-functions/procedure_probe.asl.json'))
        if set(states).intersection(call['States']):
            raise ValueError('Duplicate procedure state')
        states.update(call['States'])
        states['RouteIdentity']['Choices'].append({
            'And': [
                {'Variable': '$$.Execution.Name', 'StringEquals': CALL_NAME},
                {'Variable': '$.procedure_probe', 'IsPresent': True},
                {'Variable': '$.procedure_probe', 'BooleanEquals': True},
                {'Variable': '$.batch_id', 'IsPresent': False}
            ], 'Next': call['StartAt']
        })
    if include_call and include_copy:
        fragment = json.loads(read('step-functions/copy_probe.asl.json'))
        if set(states).intersection(fragment['States']):
            raise ValueError('Duplicate COPY state')
        states.update(fragment['States'])
        states['RouteIdentity']['Choices'].append({
            'And': [
                {'Variable': '$$.Execution.Name', 'StringEquals': COPY_NAME},
                {'Variable': '$.copy_probe', 'IsPresent': True},
                {'Variable': '$.copy_probe', 'StringEquals': COPY_RUN},
                {'Variable': '$.batch_id', 'IsPresent': False}
            ], 'Next': fragment['StartAt']
        })
    return json.dumps(flow, separators=(',', ':'))


def generate():
    resources = {}

    def add(key, kind, **properties):
        resources[key] = {'Type': 'AWS::'+kind, 'Properties': properties}

    def arn(key):
        return {'Fn::GetAtt': [key, 'Arn']}

    def allow(action, resource):
        return dict(Effect='Allow', Action=action, Resource=resource)

    def role(key, principal, grants):
        trust = dict(Effect='Allow', Principal={'Service': principal}, Action='sts:AssumeRole')
        add(key, 'IAM::Role',
            AssumeRolePolicyDocument=dict(Version='2012-10-17', Statement=[trust]),
            Policies=[dict(PolicyName=key+'Access',
                           PolicyDocument=dict(Version='2012-10-17', Statement=grants))])

    contract = json.loads(read('producer/contract.json'))
    contract = {k: contract[k] for k in ('version', 'profiles')}
    refs = json.loads(read('tests/batch-reference.json'))['batches']
    approved = {row['batch']: row['manifest_sha256'] for row in refs}
    code = f'APPROVED = {approved!r}\nCONTRACT = {contract!r}\n' + read('lambdas/validator.py')
    bucket = 'ws-retail-raw-${AWS::AccountId}'
    objects = [{'Fn::Sub': 'arn:aws:s3:::'+bucket+'/'+b+'/*'} for b in approved]
    add('ValidatorLogs', 'Logs::LogGroup', LogGroupName='/aws/lambda/ws-retail-validator', RetentionInDays=7)
    role('ValidatorRole', 'lambda.amazonaws.com', [
        allow(['s3:GetObject', 's3:GetObjectVersion'], objects),
        allow(['logs:CreateLogStream', 'logs:PutLogEvents'], arn('ValidatorLogs'))])
    add('Validator', 'Lambda::Function', FunctionName='ws-retail-validator', Runtime='python3.13',
        MemorySize=256, Timeout=60, Handler='index.handler', Role=arn('ValidatorRole'),
        Environment={'Variables': {'RAW_BUCKET': {'Fn::Sub': bucket}}}, Code={'ZipFile': code})
    buckets = [{'Fn::Sub': 'arn:aws:s3:::ws-retail-'+z+'-${AWS::AccountId}'}
               for z in ('validated', 'quarantine')]
    add('ReaderLogs', 'Logs::LogGroup', LogGroupName='/aws/lambda/ws-retail-quality-report',
        RetentionInDays=7)
    role('ReaderRole', 'lambda.amazonaws.com', [
        dict(allow('s3:ListBucket', buckets),
             Condition={'StringLike': {'s3:prefix': 'reports/B00?/*.json'}}),
        allow('s3:GetObject', [{'Fn::Sub': b['Fn::Sub']+'/reports/B00?/*.json'} for b in buckets]),
        allow(['logs:CreateLogStream', 'logs:PutLogEvents'], arn('ReaderLogs'))])
    add('Reader', 'Lambda::Function', FunctionName='ws-retail-quality-report', Runtime='python3.13',
        Timeout=30, Handler='index.handler', Role=arn('ReaderRole'),
        Environment={'Variables': {'ACCOUNT_ID': {'Ref': 'AWS::AccountId'}}},
        Code={'ZipFile': read('lambdas/quality_report.py')})
    role('WorkflowRole', 'states.amazonaws.com', [
        allow('lambda:InvokeFunction', [arn('Validator'), arn('Reader')]),
        allow(['glue:StartJobRun', 'glue:GetJobRun', 'glue:GetJobRuns', 'glue:BatchStopJobRun'],
              {'Fn::Sub': 'arn:aws:glue:${AWS::Region}:${AWS::AccountId}:job/ws-retail-etl'})])
    props = resources['WorkflowRole']['Properties']
    props['AssumeRolePolicyDocument']['Statement'][0]['Condition'] = {
        'StringEquals': {'aws:SourceAccount': {'Ref': 'AWS::AccountId'}},
        'ArnEquals': {'aws:SourceArn': {'Fn::Sub':
            'arn:aws:states:${AWS::Region}:${AWS::AccountId}:stateMachine:ws-retail-workflow'}}}
    props['Policies'][0]['PolicyDocument']['Statement'].extend([
        allow(['redshift-data:BatchExecuteStatement', 'redshift-data:ExecuteStatement', 'redshift-serverless:GetCredentials'],
              {'Ref': 'WorkgroupArn'}),
        dict(allow(['redshift-data:DescribeStatement', 'redshift-data:GetStatementResult'], '*'),
             Condition={'StringEquals': {'aws:RequestedRegion': {'Ref': 'AWS::Region'}}})])
    add('Workflow', 'StepFunctions::StateMachine', StateMachineName='ws-retail-workflow',
        StateMachineType='STANDARD', RoleArn=arn('WorkflowRole'),
        DefinitionString=definition(),
        DefinitionSubstitutions={'ValidatorArn': arn('Validator'), 'ReaderArn': arn('Reader')})
    return dict(AWSTemplateFormatVersion='2010-09-09', Resources=resources,
                Parameters={'WorkgroupArn': dict(Type='String', AllowedPattern=
                    'arn:aws:redshift-serverless:ap-southeast-1:472158500761:workgroup/[a-f0-9-]{36}')},
                Outputs={'WorkflowArn': {'Value': {'Ref':'Workflow'}}})


if __name__ == '__main__':
    (ROOT/'infrastructure/workflow.json').write_bytes((json.dumps(generate(), indent=2)+'\n').encode())
