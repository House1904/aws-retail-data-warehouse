"""Singapore workshop. Preview a CREATE change set or enforce the daily usage limit."""
import argparse
from pathlib import Path

REGION = 'ap-southeast-1'
STACK = 'ws-retail-redshift'
CHANGE = 'ws-redshift-initial'
JOB = 'ws-retail-wg'
TEMPLATE = Path(__file__).with_name('redshift.json')


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def parameters(vpc, requested, subnets):
    require(len(set(requested)) == len(requested) == 3, 'Choose three different subnets')
    require({s['SubnetId'] for s in subnets} == set(requested), 'Subnet mismatch')
    require(len({s['AvailabilityZone'] for s in subnets}) == 3, 'Need three distinct AZs')
    for s in subnets:
        require(s['VpcId'] == vpc and s['State'] == 'available', 'Check VPC and subnet state')
        require(s['AvailableIpAddressCount'] > 0, 'No free IPs')
    return [dict(ParameterKey='VpcId', ParameterValue=vpc),
            dict(ParameterKey='SubnetIds', ParameterValue=','.join(requested))]


def preview(session, vpc, ids):
    ec2 = session.client('ec2')
    params = parameters(vpc, ids, ec2.describe_subnets(SubnetIds=ids)['Subnets'])
    cf = session.client('cloudformation')
    template = TEMPLATE.read_text(encoding='utf-8')
    cf.validate_template(TemplateBody=template)
    result = cf.create_change_set(StackName=STACK, ChangeSetName=CHANGE, ChangeSetType='CREATE',
                                  TemplateBody=template, Parameters=params, Capabilities=['CAPABILITY_IAM'])
    arn = result['Id']
    print(arn, flush=True)
    try:
        cf.get_waiter('change_set_create_complete').wait(ChangeSetName=arn)
    finally:
        detail = cf.describe_change_set(ChangeSetName=arn)
        print(detail['Status'], detail.get('StatusReason', ''))
        for change in detail.get('Changes', []):
            r = change['ResourceChange']
            print(r['Action'], r['LogicalResourceId'], r['ResourceType'], r.get('Replacement', '-'))
    print('Preview only. No change set executed.')


def limit(client, arn):
    wanted = dict(resourceArn=arn, usageType='serverless-compute', period='daily',
                  amount=4, breachAction='deactivate')
    def daily():
        # ListUsageLimits accepts only one of resourceArn and usageType.
        args = dict(resourceArn=arn)
        found = []
        while True:
            page = client.list_usage_limits(**args)
            found.extend(x for x in page['usageLimits']
                         if x['period'] == 'daily' and x['usageType'] == 'serverless-compute')
            if not page.get('nextToken'):
                return found
            args['nextToken'] = page['nextToken']
    limits = daily()
    if not limits:
        client.create_usage_limit(**wanted)
        limits = daily()
    require(len(limits) == 1 and all(limits[0].get(k) == v for k,v in wanted.items()),
            'Check daily limit in console before SQL. No existing limit was changed.')
    print('DAILY_LIMIT_OK', limits[0]['usageLimitId'], '4 RPU-hours / deactivate')


def main():
    import boto3
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest='action', required=True)
    plan = commands.add_parser('preview')
    plan.add_argument('--vpc', required=True)
    plan.add_argument('--subnets', required=True, nargs=3)
    commands.add_parser('limit')
    args = parser.parse_args()
    session = boto3.Session(region_name=REGION)
    if args.action == 'preview':
        return preview(session, args.vpc, args.subnets)
    cf = session.client('cloudformation')
    stack = cf.describe_stacks(StackName=STACK)['Stacks'][0]
    require(stack['StackStatus'] in ('CREATE_COMPLETE','UPDATE_COMPLETE'), 'Stack not ready')
    outputs = {x['OutputKey']:x['OutputValue'] for x in stack['Outputs']}
    require(outputs['WorkgroupName'] == JOB, 'Unexpected workgroup')
    rs = session.client('redshift-serverless')
    w = rs.get_workgroup(workgroupName=JOB)['workgroup']
    require(w['status'] == 'AVAILABLE' and not w['publiclyAccessible']
            and w['namespaceName'] == 'ws-retail-ns' and w['baseCapacity'] == 4
            and w['maxCapacity'] == 8 and w['securityGroupIds'] == [outputs['SecurityGroupId']],
            'Check workgroup configuration')
    limit(rs, w['workgroupArn'])


if __name__ == '__main__':
    main()
