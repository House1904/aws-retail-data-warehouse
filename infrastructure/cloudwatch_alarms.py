"""Review and inspect workshop alarms. No deployment or state changes."""
import argparse
import json
from pathlib import Path
from . import sns_alerts as sns
from redshift.reconcile_b001 import REGION, require

baseline = sns.baseline
STACK = 'ws-retail-alarms'
PATH = Path(__file__).with_suffix('.json')


def template():
    resources = {}

    def add(key, suffix, namespace, metric, dimension, value, note,
            statistic='Sum', threshold=1, periods=1):
        props = dict(AlarmName=baseline.PREFIX+suffix, AlarmDescription=note,
                     Namespace='AWS/'+namespace, MetricName=metric,
                     Dimensions=[dict(Name=dimension,Value=value)], Statistic=statistic,
                     Period=300, EvaluationPeriods=periods, DatapointsToAlarm=periods,
                     Threshold=threshold, ComparisonOperator='GreaterThanOrEqualToThreshold',
                     TreatMissingData='notBreaching', ActionsEnabled=True, AlarmActions=[sns.ARN])
        resources[key] = dict(Type='AWS::CloudWatch::Alarm',Properties=props)

    for name in baseline.FUNCTIONS:
        fn = baseline.PREFIX+name
        add(name.title().replace('-','')+'Errors', name+'-errors', 'Lambda','Errors','FunctionName',fn,
            'Function error. Inspect /aws/lambda/'+fn+' and the affected batch before retrying.')
    add('DispatcherThrottles','dispatcher-throttles','Lambda','Throttles','FunctionName',
        baseline.PREFIX+'dispatcher','Inspect dispatcher concurrency and the manifest queue.')
    for kind in ('Failed','TimedOut','Aborted'):
        add('Workflow'+kind,'workflow-'+kind.lower(),'States','Executions'+kind,
            'StateMachineArn',baseline.FLOW,
            'Execution '+kind+'. Inspect workflow history and the pipeline lock before retrying.')
    add('ManifestDLQ','manifest-dlq-visible','SQS','ApproximateNumberOfMessagesVisible',
        'QueueName','ws-retail-manifest-dlq','Inspect dead letters and event delivery. Do not purge.',
        statistic='Maximum')
    add('ManifestAge','manifest-age','SQS','ApproximateAgeOfOldestMessage',
        'QueueName','ws-retail-manifests','Check scheduler, dispatcher mode and lock. Check for an intentional pause.',
        statistic='Maximum',threshold=900,periods=2)
    return dict(AWSTemplateFormatVersion='2010-09-09',
                Description='Retail workshop alarms with ALARM-only SNS actions',Resources=resources)


def plan():
    doc = template()
    require(json.loads(PATH.read_text(encoding='utf8'))==doc and len(PATH.read_bytes())<=51200,
            'Review cloudwatch_alarms.json')
    print('ALARMS_PLAN_OK 10 alarms 5 Lambda 3 States 2 SQS')
    return doc


def inventory(cw):
    alarms = {}
    for page in baseline.pages(cw.describe_alarms,'NextToken', AlarmNamePrefix=baseline.PREFIX,
                               AlarmTypes=['MetricAlarm','CompositeAlarm']):
        for kind in ('MetricAlarms','CompositeAlarms'):
            for alarm in page.get(kind,[]):
                name = alarm['AlarmName']
                require(name not in alarms,'Duplicate alarm '+name)
                alarms[name] = alarm
    return alarms


def compare(doc, alarms):
    expected = {r['Properties']['AlarmName']:r['Properties'] for r in doc['Resources'].values()}
    require(set(alarms)==set(expected),'Review alarm inventory '+str(sorted(set(alarms)^set(expected))))
    states = {}
    for name,props in sorted(expected.items()):
        actual = alarms[name]
        for key,value in props.items():
            require(actual.get(key)==value,name+' drift: '+key)
        require(not any(actual.get(k) for k in ('OKActions','InsufficientDataActions','Metrics',
                                                'AlarmRule','Unit','ExtendedStatistic','ThresholdMetricId')),
                'Unexpected actions or metric configuration '+name)
        state = actual['StateValue']
        require(state in ('OK','ALARM','INSUFFICIENT_DATA'),'Unexpected state '+name)
        print(name,state)
        states[name] = state
    return states


def run(action,session=None):
    require(action in ('plan','preview','verify'),'Unknown action')
    doc = plan()
    if action=='plan':
        return
    sns.run('check-email',session)
    before = baseline.access.a.snapshot(session)
    alarms = inventory(session.client('cloudwatch'))
    if action=='preview':
        require(not alarms,'Review existing project alarms before CREATE: '+str(sorted(alarms)))
        print('TARGET',sns.ARN)
    else:
        baseline.access.a.template(session.client('cloudformation'),STACK,doc)
        states = compare(doc,alarms)
        print('ALARM_STATES', {v:list(states.values()).count(v) for v in
                               ('OK','ALARM','INSUFFICIENT_DATA')})
        if any(v!='OK' for v in states.values()):
            print('REVIEW alarm states separately from configuration')
    require(baseline.access.a.snapshot(session)==before,'Ledger changed during check')
    print('ALARMS_'+action.upper()+'_OK', '10 additions' if action=='preview' else '10 configured',
          'PAUSED DISABLED')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','verify'])
    mode = parser.parse_args().action
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(mode,aws)
