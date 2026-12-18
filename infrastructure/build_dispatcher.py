"""Generate paused dispatcher stack. Live permissions belong to a later update."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def generate():
    resources = {}

    def add(key, kind, **props):
        resources[key] = {'Type': 'AWS::' + kind, 'Properties': props}

    def arn(key):
        return {'Fn::GetAtt': [key, 'Arn']}

    def grant(actions, resource):
        return dict(Effect='Allow', Action=actions, Resource=resource)

    def role(key, service, grants, **extra):
        trust = dict(Effect='Allow', Principal={'Service': service},
                     Action='sts:AssumeRole', **extra)
        add(key, 'IAM::Role',
            AssumeRolePolicyDocument=dict(Version='2012-10-17', Statement=[trust]),
            Policies=[dict(PolicyName=key+'Access',
                           PolicyDocument=dict(Version='2012-10-17', Statement=grants))])

    name = 'ws-retail-dispatcher'
    add('Control', 'DynamoDB::Table', TableName='ws-retail-control',
        BillingMode='PAY_PER_REQUEST', AttributeDefinitions=[dict(AttributeName='pk', AttributeType='S')],
        KeySchema=[dict(AttributeName='pk', KeyType='HASH')])
    add('Logs', 'Logs::LogGroup', LogGroupName='/aws/lambda/'+name, RetentionInDays=7)
    probe = grant(['dynamodb:PutItem', 'dynamodb:DeleteItem'], arn('Control'))
    probe['Condition'] = {'ForAllValues:StringEquals': {'dynamodb:LeadingKeys': ['PROBE#LOCK']}}
    reference = json.loads((ROOT/'tests/batch-reference.json').read_text())
    approved = {x['batch']: x['manifest_sha256'] for x in reference['batches']}
    read = grant(['dynamodb:GetItem'], arn('Control'))
    read['Condition'] = {'ForAllValues:StringEquals': {'dynamodb:LeadingKeys': ['STATE#PIPELINE','LOCK#PIPELINE']}}
    manifests = [{'Fn::Sub': 'arn:${AWS::Partition}:s3:::ws-retail-raw-${AWS::AccountId}/'+b+'/manifest.json'}
                 for b in sorted(approved)]
    role('DispatcherRole', 'lambda.amazonaws.com', [
        probe, read, grant(['s3:GetObject'], manifests),
        grant(['logs:CreateLogStream', 'logs:PutLogEvents'], arn('Logs'))])
    # Inline Lambda has one index.py. Embed the same pure decisions used by preflight.
    state = (ROOT/'lambdas/batch_state.py').read_text(encoding='utf8')
    gate = (ROOT/'lambdas/dispatch_gate.py').read_text(encoding='utf8')
    claim = (ROOT/'lambdas/dispatch_claim.py').read_text(encoding='utf8')
    finish = (ROOT/'lambdas/dispatch_finish.py').read_text(encoding='utf8')
    dispatcher = (ROOT/'lambdas/dispatcher.py').read_text(encoding='utf8')
    code = '\n'.join(['APPROVED = '+repr(approved), state.split('def conditional_failure(')[0],
                       gate.replace('from .batch_state import decide',''),
                       claim.replace('from .dispatch_gate import classify',''),
                       finish.replace('from .dispatch_gate import classify',''), dispatcher])
    compile(code, 'index.py', 'exec')
    add('Dispatcher', 'Lambda::Function', FunctionName=name, Runtime='python3.13',
        Handler='index.handler', Timeout=30, MemorySize=256, Role=arn('DispatcherRole'),
        Code={'ZipFile': code}, Environment={'Variables': {'TABLE': {'Ref': 'Control'}, 'MODE': 'PAUSED',
            'RAW_BUCKET': {'Fn::Sub': 'ws-retail-raw-${AWS::AccountId}'}}})
    role('ScheduleRole', 'scheduler.amazonaws.com', [grant('lambda:InvokeFunction', arn('Dispatcher'))],
         Condition={'StringEquals': {'aws:SourceAccount': {'Ref': 'AWS::AccountId'}},
                    'ArnEquals': {'aws:SourceArn': {'Fn::Sub':
                        'arn:aws:scheduler:${AWS::Region}:${AWS::AccountId}:schedule-group/default'}}})
    add('Schedule', 'Scheduler::Schedule', Name=name, State='DISABLED',
        ScheduleExpression='rate(1 minute)', FlexibleTimeWindow={'Mode': 'OFF'},
        Target=dict(Arn=arn('Dispatcher'), RoleArn=arn('ScheduleRole'),
                    Input='{"action":"tick"}', RetryPolicy={'MaximumRetryAttempts': 0}))
    return dict(AWSTemplateFormatVersion='2010-09-09', Resources=resources)


if __name__ == '__main__':
    (ROOT/'infrastructure/dispatcher.json').write_bytes((json.dumps(generate(), indent=2)+'\n').encode())
