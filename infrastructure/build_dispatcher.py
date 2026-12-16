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
    role('DispatcherRole', 'lambda.amazonaws.com', [
        probe, grant(['logs:CreateLogStream', 'logs:PutLogEvents'], arn('Logs'))])
    reference = json.loads((ROOT/'tests/batch-reference.json').read_text())
    approved = {x['batch']: x['manifest_sha256'] for x in reference['batches']}
    code = 'APPROVED = ' + repr(approved) + '\n' + (ROOT/'lambdas/dispatcher.py').read_text(encoding='utf8')
    add('Dispatcher', 'Lambda::Function', FunctionName=name, Runtime='python3.13',
        Handler='index.handler', Timeout=30, MemorySize=256, Role=arn('DispatcherRole'),
        Code={'ZipFile': code}, Environment={'Variables': {'TABLE': {'Ref': 'Control'}, 'MODE': 'PAUSED'}})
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
