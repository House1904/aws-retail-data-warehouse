"""Review the workshop alarm topic. No subscribe, publish or deployment calls."""
import argparse
import json
from pathlib import Path
from . import monitoring_baseline as baseline
from redshift.reconcile_b001 import ACCOUNT, REGION, require

NAME = 'ws-retail-alerts'
STACK = 'ws-retail-sns'
ARN = baseline.TOPIC + NAME
SOURCE = f'arn:aws:cloudwatch:{REGION}:{ACCOUNT}:alarm:ws-retail-*'
PATH = Path(__file__).with_suffix('.json')


def policy(resource):
    return dict(Version='2012-10-17', Id='RetailAlarmNotifications', Statement=[dict(
        Sid='AllowWorkshopCloudWatch', Effect='Allow',
        Principal={'Service':'cloudwatch.amazonaws.com'}, Action='SNS:Publish',
        Resource=resource, Condition={
            'StringEquals':{'aws:SourceAccount':ACCOUNT},
            'ArnLike':{'aws:SourceArn':SOURCE}})])


def template():
    ref = {'Ref':'Alerts'}
    return dict(AWSTemplateFormatVersion='2010-09-09',
        Description='Workshop CloudWatch alarm topic in Singapore. No subscriptions.',
        Resources=dict(
            Alerts=dict(Type='AWS::SNS::Topic',Properties=dict(TopicName=NAME)),
            AlertsPolicy=dict(Type='AWS::SNS::TopicPolicy',
                Properties=dict(Topics=[ref],PolicyDocument=policy(ref)))),
        Outputs=dict(TopicArn=dict(Value=ref)))


def plan():
    require(json.loads(PATH.read_text(encoding='utf8'))==template(), 'Review sns_alerts.json')
    print('SNS_PLAN_OK 2 resources NO_SUBSCRIPTION NO_PUBLISH')


def available(sns):
    for page in baseline.pages(sns.list_topics,'NextToken'):
        for t in page.get('Topics',[]):
            require(not t['TopicArn'].startswith(baseline.TOPIC+baseline.PREFIX),
                    'Existing workshop topic. Review before creating another.')


def check_policy(doc):
    expected = policy(ARN)
    require(doc.get('Version')==expected['Version'] and len(doc['Statement'])==1,
            'Unexpected policy version or statement count')
    actual = doc['Statement'][0]
    def normalize(obj):
        if isinstance(obj,list):
            return normalize(obj[0]) if len(obj)==1 else obj
        if isinstance(obj,dict):
            return {k:normalize(v) for k,v in obj.items()}
        return obj
    require(normalize(actual)==expected['Statement'][0],'Review SNS topic permissions')


def verify(session, email=False):
    cf = session.client('cloudformation')
    baseline.access.a.template(cf,STACK,template())
    item = cf.describe_stack_resource(StackName=STACK,LogicalResourceId='Alerts')['StackResourceDetail']
    require(item['ResourceType']=='AWS::SNS::Topic' and item['PhysicalResourceId']==ARN,
            'Unexpected topic binding')
    sns = session.client('sns')
    attrs = sns.get_topic_attributes(TopicArn=ARN)['Attributes']
    require(attrs['TopicArn']==ARN and attrs['Owner']==ACCOUNT,'Unexpected SNS identity')
    check_policy(json.loads(attrs['Policy']))
    confirmed = int(attrs['SubscriptionsConfirmed'])
    pending = int(attrs['SubscriptionsPending'])
    print('SNS_TOPIC_OK',NAME,'confirmed',confirmed,'pending',pending)
    if email:
        subscriptions = [s for page in baseline.pages(sns.list_subscriptions_by_topic,
            'NextToken',TopicArn=ARN) for s in page.get('Subscriptions',[])]
        require(confirmed==1 and pending==0 and len(subscriptions)==1,
                'Expected one confirmed email and no pending subscriptions')
        sub = subscriptions[0]
        require(sub['TopicArn']==ARN and sub['Protocol']=='email' and
                sub['SubscriptionArn'].startswith(ARN+':'),'Check email confirmation')
        print('SNS_EMAIL_CONFIRMED delivery untested')
    else:
        require(confirmed==pending==0,'Unexpected subscriptions, review topic before continuing')


def run(action,session=None):
    require(action in ('plan','preview','verify','check-email'),'Unknown action')
    plan()
    if action=='plan':
        return
    baseline.access.run('verify',session)
    before = baseline.access.a.snapshot(session)
    if action=='preview':
        available(session.client('sns'))
    else:
        verify(session,action=='check-email')
    require(baseline.access.a.snapshot(session)==before,'Pipeline changed during check')
    print('SNS_'+action.upper().replace('-','_')+'_OK PAUSED DISABLED')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','verify','check-email'])
    mode = parser.parse_args().action
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(mode,aws)
