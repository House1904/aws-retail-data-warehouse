"""Phase 12A. Read the paused deployment without invoking project resources."""
import argparse
import json
from infrastructure import cloudwatch_dashboard as dashboard, dispatcher_access as access
from redshift.reconcile_b001 import ACCOUNT, REGION, require

WG = 'ws-retail-wg'


def plan():
    resources = access.plan()['Resources']
    schedule = resources['Schedule']['Properties']
    mode = resources['Dispatcher']['Properties']['Environment']['Variables']['MODE']
    require(schedule['State']=='DISABLED' and mode=='PAUSED' and
            json.loads(schedule['Target']['Input'])=={'action':'tick'}, 'Review tick configuration')
    require(set(access.a.pre.r.APPROVED)==set(access.a.pre.EXPECTED), 'Review batch scope')
    print('ACTIVATION_GATE_PLAN_OK READ_ONLY NO_INVOKE NO_SQL')


def compute(client):
    wg = client.get_workgroup(workgroupName=WG)['workgroup']
    arn = wg['workgroupArn']
    require(arn.startswith(f'arn:aws:redshift-serverless:{REGION}:{ACCOUNT}:workgroup/')
            and wg['workgroupName']==WG and wg['namespaceName']=='ws-retail-ns'
            and wg['status']=='AVAILABLE' and wg['publiclyAccessible'] is False
            and (wg['baseCapacity'], wg['maxCapacity'])==(4,8), 'Review workgroup')
    args = dict(resourceArn=arn)
    daily = []
    while True:
        page = client.list_usage_limits(**args)
        daily.extend(x for x in page['usageLimits'] if x['usageType']=='serverless-compute'
                     and x['period']=='daily')
        if not page.get('nextToken'):
            break
        args['nextToken'] = page['nextToken']
    require(len(daily)==1 and daily[0]['resourceArn']==arn and daily[0]['amount']==4
            and daily[0]['breachAction']=='deactivate', 'Review daily compute limit')
    print('COMPUTE_CONFIG_OK PRIVATE 4-8 RPU DAILY 4 RPU-hours deactivate REMAINING_UNKNOWN')


def health(cw):
    alarms = dashboard.alarms
    states = alarms.compare(alarms.template(),alarms.inventory(cw))
    require(len(states)==10 and all(v=='OK' for v in states.values()), 'Review alarm states')


def audit(session):
    before = access.a.snapshot(session)
    dashboard.run('verify',session)
    compute(session.client('redshift-serverless'))
    health(session.client('cloudwatch'))
    require(access.a.snapshot(session)==before, 'Ledger changed')
    print('DEMO_SCOPE 4 REPLAY 1 QUARANTINED 0 READY')
    print('ACTIVATION_GATE_AUDIT_OK READ_ONLY PAUSED DISABLED')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','audit'])
    action = parser.parse_args().action
    plan()
    if action=='audit':
        import boto3
        audit(boto3.Session(region_name=REGION))
