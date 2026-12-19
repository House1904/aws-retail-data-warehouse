"""Phase 11A. Read monitoring metadata only for the paused workshop."""
import argparse
import json
from pathlib import Path
from . import dispatcher_access as access
from redshift.reconcile_b001 import REGION, ACCOUNT, require

PREFIX = 'ws-retail-'
LOG_PREFIX = '/aws/lambda/'+PREFIX
FUNCTIONS = ('ingestion','validator','quality-report','dispatcher')
TOPIC = f'arn:aws:sns:{REGION}:{ACCOUNT}:'
FLOW = access.a.workflow.ARN


def plan():
    groups = {}
    for stem in ('ingestion','workflow_commit','dispatcher_access'):
        resources = json.loads(Path(__file__).with_name(stem+'.json').read_text(encoding='utf8'))['Resources']
        for resource in resources.values():
            if resource['Type']=='AWS::Logs::LogGroup':
                props = resource['Properties']
                groups[props['LogGroupName']] = props['RetentionInDays']
    require(groups=={LOG_PREFIX+name:7 for name in FUNCTIONS}, 'Review log group baseline')
    print('MONITORING_PLAN_OK READ_ONLY 4 Lambda log groups')
    return groups


def pages(method, token, **kwargs):
    seen = set()
    while True:
        page = method(**kwargs)
        yield page
        value = page.get(token)
        if not value:
            return
        require(value not in seen, 'Repeated pagination token')
        seen.add(value)
        kwargs[token] = value


def logging(session, expected):
    logs = session.client('logs')
    groups = {item['logGroupName']:item for page in pages(logs.describe_log_groups,
              'nextToken',logGroupNamePrefix=LOG_PREFIX) for item in page['logGroups']}
    functions = session.client('lambda')
    differences = []
    for name,days in sorted(expected.items()):
        cfg = functions.get_function_configuration(FunctionName=name.split('/')[-1])
        actual = cfg.get('LoggingConfig',{}).get('LogGroup') or '/aws/lambda/'+cfg['FunctionName']
        item = groups.get(name)
        retention = item.get('retentionInDays','NEVER_EXPIRE') if item else 'MISSING'
        ok = retention==days and actual==name
        if not ok:
            differences.append(name)
        print('LAMBDA_LOG',name,'retention',retention,'binding',actual==name,'OK' if ok else 'REVIEW')
    machine = session.client('stepfunctions').describe_state_machine(stateMachineArn=FLOW)
    config = machine.get('loggingConfiguration',{})
    print('WORKFLOW_LOG_LEVEL',config.get('level','OFF'),'includeExecutionData',
          config.get('includeExecutionData','UNSPECIFIED'),'destinations',len(config.get('destinations',[])))
    glue = session.client('glue').get_job(JobName=PREFIX+'etl')['Job']
    require(glue['Name']==PREFIX+'etl','Unexpected Glue job')
    args = glue.get('DefaultArguments',{})
    print('GLUE_VERSION',glue.get('GlueVersion','UNSPECIFIED'),
          'metrics_arg',args.get('--enable-metrics','UNSET'),
          'observability_arg',args.get('--enable-observability-metrics','UNSET'))
    return differences


def inventory(session):
    cw = session.client('cloudwatch')
    alarms = []
    for page in pages(cw.describe_alarms,'NextToken',AlarmNamePrefix=PREFIX,
                      AlarmTypes=['MetricAlarm','CompositeAlarm']):
        for kind in ('MetricAlarms','CompositeAlarms'):
            for alarm in page.get(kind,[]):
                if alarm['AlarmName'].startswith(PREFIX):
                    alarms.append(alarm)
    dashboards = {item['DashboardName'] for page in pages(cw.list_dashboards,'NextToken',
                  DashboardNamePrefix=PREFIX) for item in page.get('DashboardEntries',[])
                  if item['DashboardName'].startswith(PREFIX)}
    sns = session.client('sns')
    topics = {t['TopicArn'] for page in pages(sns.list_topics,'NextToken')
              for t in page.get('Topics',[]) if t['TopicArn'].startswith(TOPIC+PREFIX)}
    confirmed = set()
    for arn in sorted(topics):
        attrs = sns.get_topic_attributes(TopicArn=arn)['Attributes']
        n = int(attrs['SubscriptionsConfirmed'])
        if n>0:
            confirmed.add(arn)
        print('SNS_TOPIC',arn[len(TOPIC):],'confirmed',n,'pending',attrs['SubscriptionsPending'])
    linked = 0
    for alarm in sorted(alarms,key=lambda a:a['AlarmName']):
        active = bool(alarm['ActionsEnabled'] and confirmed.intersection(alarm.get('AlarmActions',[])))
        linked += int(active)
        print('ALARM',alarm['AlarmName'],alarm['StateValue'],'enabled',alarm['ActionsEnabled'],
              'confirmed_project_sns',active)
    for name in sorted(dashboards):
        print('DASHBOARD',name)
    print('PROJECT_INVENTORY alarms=%d dashboards=%d topics=%d linked_alarms=%d' %
          (len(alarms),len(dashboards),len(topics),linked))
    if not linked:
        print('REVIEW no enabled project alarm linked directly to a confirmed project SNS topic')
    return len(alarms),len(dashboards),len(topics),linked


def run(action,session=None):
    require(action in ('plan','audit'),'Unknown action')
    expected = plan()
    if action=='plan':
        return
    access.run('verify',session)
    row = access.a.snapshot(session)
    differences = logging(session,expected)
    inventory(session)
    require(access.a.snapshot(session)==row,'Main ledger changed during inventory')
    require(not differences,'Review Lambda logging drift: '+', '.join(differences))
    print('MONITORING_BASELINE_OK READ_ONLY PAUSED DISABLED')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','audit'])
    mode = parser.parse_args().action
    aws = None
    if mode=='audit':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(mode,aws)
