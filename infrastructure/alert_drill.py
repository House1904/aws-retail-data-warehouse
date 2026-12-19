"""Read-only checks for a temporary CloudWatch to SNS delivery drill."""
import argparse
import json
from pathlib import Path
from infrastructure import cloudwatch_dashboard as dashboard, sns_alerts as sns
from redshift.reconcile_b001 import ACCOUNT, REGION, require

STACK = 'ws-retail-alert-drill'
NAME = 'ws-retail-test-email-11e'
PATH = Path(__file__).with_suffix('.json')


def properties():
    # Errors is a count. A negative sum cannot trigger a real incident.
    return dict(AlarmName=NAME, AlarmDescription='TEST ONLY | FCAJ email drill | No pipeline incident',
                ActionsEnabled=True, AlarmActions=[sns.ARN],
                Namespace='AWS/Lambda', MetricName='Errors', Statistic='Sum',
                Dimensions=[dict(Name='FunctionName', Value='ws-retail-dispatcher')],
                Period=60, EvaluationPeriods=1, DatapointsToAlarm=1,
                ComparisonOperator='LessThanThreshold', Threshold=0,
                TreatMissingData='notBreaching')


def template():
    return dict(AWSTemplateFormatVersion='2010-09-09',
                Resources=dict(EmailDrill=dict(Type='AWS::CloudWatch::Alarm',
                                               Properties=properties())))


def check_alarm(alarm):
    require(alarm['AlarmArn']==dashboard.PREFIX+NAME, 'Unexpected alarm ARN')
    require(all(alarm.get(k)==v for k,v in properties().items()), 'Drill alarm drift')
    require(not any(alarm.get(k) for k in ('OKActions','InsufficientDataActions','Metrics')),
            'Unexpected alarm actions or metrics')
    require(alarm['StateValue']=='OK', 'Wait for OK before proceeding')


def run(mode, session=None):
    require(mode in ('plan','preview','ready','history','cleanup-check'), 'Unknown mode')
    require(json.loads(PATH.read_text(encoding='utf8'))==template(), 'Review alert_drill.json')
    print('ALERT_DRILL_PLAN_OK 1 temporary alarm NO_PUBLISH NO_TRIGGER')
    if mode=='plan':
        return
    require(session.region_name==REGION and
            session.client('sts').get_caller_identity()['Account']==ACCOUNT, 'Wrong target')
    cw = session.client('cloudwatch')
    found = cw.describe_alarms(AlarmNames=[NAME], AlarmTypes=['MetricAlarm','CompositeAlarm'])
    if mode in ('preview','cleanup-check'):
        require(not found.get('MetricAlarms') and not found.get('CompositeAlarms'),
                'Review existing test alarm')
        dashboard.run('verify',session)
        print('ALERT_DRILL_'+mode.upper().replace('-','_')+'_OK PAUSED DISABLED')
        return
    sns.run('check-email',session)
    cf = session.client('cloudformation')
    item = cf.describe_stack_resource(StackName=STACK, LogicalResourceId='EmailDrill')['StackResourceDetail']
    require(item['PhysicalResourceId']==NAME and item['ResourceType']=='AWS::CloudWatch::Alarm'
            and item['ResourceStatus']=='CREATE_COMPLETE', 'Unexpected drill resource')
    alarm, = found['MetricAlarms']
    check_alarm(alarm)
    events = cw.describe_alarm_history(AlarmName=NAME, HistoryItemType='Action',
                                       StartDate=alarm['AlarmConfigurationUpdatedTimestamp'],
                                       MaxRecords=20)
    require(not events.get('NextToken'), 'Review full action history')
    actions = events['AlarmHistoryItems']
    if mode=='ready':
        require(not actions, 'Prior action detected. Check history before repeating.')
        print('ALERT_DRILL_READY_OK', NAME, 'NO_TRIGGER')
    else:
        for event in actions:
            print(event['Timestamp'],event['HistorySummary'])
        require(actions, 'No action recorded yet. Recheck history without retriggering.')
        print('REVIEW_SNS_ACTION_AND_INBOX', sns.ARN)


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('mode',choices=['plan','preview','ready','history','cleanup-check'])
    action = parser.parse_args().mode
    aws = None
    if action!='plan':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(action,aws)
