"""One regional operations view on the shared CloudWatch dashboard list."""
import argparse
import json
from pathlib import Path
from infrastructure import cloudwatch_alarms as alarms
from redshift.reconcile_b001 import ACCOUNT, REGION, require

NAME = 'ws-retail-operations'
STACK = 'ws-retail-dashboard'
PATH = Path(__file__).with_suffix('.json')
PREFIX = f'arn:aws:cloudwatch:{REGION}:{ACCOUNT}:alarm:'
COLORS = ['#0073bb','#00876c','#9059c8','#d86613','#d13212']


def body():
    props = [r['Properties'] for r in alarms.template()['Resources'].values()]
    names = sorted(p['AlarmName'] for p in props)
    require(len(set(names))==10,'Review Phase 11C alarms')
    widgets = []

    def add(kind,x,y,width,height,**details):
        widgets.append(dict(type=kind,x=x,y=y,width=width,height=height,properties=details))

    add('text',0,0,24,2,markdown=(
        '# Retail warehouse operations  |  Singapore\n'
        'Five-minute periods. Missing samples can mean idle resources. '
        'For a backlog, check scheduler state, dispatcher mode and pipeline lock. '
        'A successful workflow can include quarantine.'))
    add('alarm',0,2,24,6,title='Alarm status',alarms=[PREFIX+n for n in names],
        sortBy='stateUpdatedTimestamp')

    def chart(title,stat,series,threshold=None):
        i = len(widgets)-2
        lines = [[ns,metric,dim,value,dict(label=label,color=COLORS[j])]
                 for j,(ns,metric,dim,value,label) in enumerate(series)]
        opts = {}
        if threshold is not None:
            opts['annotations'] = dict(horizontal=[dict(value=threshold,color='#d13212',
                                                       label='Alarm threshold')])
        add('metric',12*(i%2),8+6*(i//2),12,6,title=title,region=REGION,metrics=lines,
            stat=stat,period=300,view='timeSeries',stacked=False,legend=dict(position='bottom'),
            yAxis=dict(left=dict(min=0)),**opts)

    def group(namespace,dim,value,pairs):
        return [(namespace,key,dim,value,label) for key,label in pairs]

    def functions(metric):
        return [('AWS/Lambda',metric,'FunctionName','ws-retail-'+fn,fn)
                for fn in alarms.baseline.FUNCTIONS]

    queue = 'ws-retail-manifests'
    chart('Manifest queue | peak messages','Maximum',group('AWS/SQS','QueueName',queue,[
        ('ApproximateNumberOfMessagesVisible','Waiting'),
        ('ApproximateNumberOfMessagesNotVisible','In flight'),
        ('ApproximateNumberOfMessagesDelayed','Delayed')]))
    chart('Oldest manifest | seconds (alarm after two periods)','Maximum',
          group('AWS/SQS','QueueName',queue,[('ApproximateAgeOfOldestMessage','Oldest')]),900)
    chart('Dead-letter queue | peak visible messages','Maximum',group('AWS/SQS','QueueName',
          'ws-retail-manifest-dlq',[('ApproximateNumberOfMessagesVisible','Visible')]),1)
    chart('Dispatcher | throttled requests','Sum',group('AWS/Lambda','FunctionName',
          'ws-retail-dispatcher',[('Throttles','Throttles')]),1)
    chart('Lambda | invocations','Sum',functions('Invocations'))
    chart('Lambda | errors','Sum',functions('Errors'),1)
    chart('Workflow | starts and completions','Sum',group('AWS/States','StateMachineArn',
          alarms.baseline.FLOW,[('ExecutionsStarted','Started'),('ExecutionsSucceeded','Succeeded')]))
    chart('Workflow | unsuccessful executions','Sum',group('AWS/States','StateMachineArn',
          alarms.baseline.FLOW,[('ExecutionsFailed','Failed'),('ExecutionsTimedOut','Timed out'),
                               ('ExecutionsAborted','Aborted')]),1)
    return dict(start='-PT24H',periodOverride='inherit',widgets=widgets)


def template():
    props = dict(DashboardName=NAME,DashboardBody=json.dumps(body(),separators=(',',':')))
    return dict(AWSTemplateFormatVersion='2010-09-09',
                Resources=dict(Operations=dict(Type='AWS::CloudWatch::Dashboard',Properties=props)))


def plan():
    doc = template()
    require(len(PATH.read_bytes())<=51200 and json.loads(PATH.read_text(encoding='utf8'))==doc,
            'Review cloudwatch_dashboard.json')
    print('DASHBOARD_PLAN_OK 1 dashboard 10 widgets 10 alarms')
    return doc


def available(cw):
    for page in alarms.baseline.pages(cw.list_dashboards,'NextToken',DashboardNamePrefix='ws-retail-'):
        require(not page.get('DashboardEntries'),'Existing project dashboard. Review before CREATE')


def verify(session,cw,doc):
    cf = session.client('cloudformation')
    alarms.baseline.access.a.template(cf,STACK,doc)
    resource = cf.describe_stack_resource(StackName=STACK,LogicalResourceId='Operations')['StackResourceDetail']
    require(resource['ResourceType']=='AWS::CloudWatch::Dashboard'
            and resource['PhysicalResourceId']==NAME,'Unexpected dashboard binding')
    live = cw.get_dashboard(DashboardName=NAME)
    require(live['DashboardName']==NAME and json.loads(live['DashboardBody'])==body(),
            'Dashboard configuration drift')


def run(action,session=None):
    require(action in ('plan','preview','verify'),'Unknown action')
    doc = plan()
    if action=='plan':
        return
    alarms.run('verify',session)
    before = alarms.baseline.access.a.snapshot(session)
    cw = session.client('cloudwatch')
    if action=='preview':
        available(cw)
    else:
        verify(session,cw,doc)
    require(alarms.baseline.access.a.snapshot(session)==before,'Pipeline ledger changed')
    print('DASHBOARD_'+action.upper()+'_OK',NAME,'PAUSED DISABLED')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','verify'])
    mode = parser.parse_args().action
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=REGION)
    run(mode,aws)
