"""Phase 14C. Inspect the QuickSight network without writing to AWS."""
import argparse
import json
from pathlib import Path

from infrastructure import bi_readiness as bi
from redshift.reconcile_b001 import ACCOUNT, REGION, paused, require

STACK = 'ws-retail-bi-network'
NAME = 'ws-retail-bi-vpc'
PATH = Path(__file__).with_suffix('.json')


def ref(name):
    return {'Ref':name}


def template():
    port = dict(IpProtocol='tcp', FromPort=5439, ToPort=5439)
    wh = ref('WarehouseGroup')
    net = {'Fn::GetAtt':['QuickGroup','GroupId']}
    base = 'arn:aws:ec2:${AWS::Region}:${AWS::AccountId}:'
    targets = [{'Fn::Sub':base+item} for item in
               ('network-interface/*','subnet/${SubnetA}','subnet/${SubnetB}','security-group/${QuickGroup.GroupId}')]
    statements = [
        dict(Effect='Allow',Action=['ec2:DescribeSubnets','ec2:DescribeSecurityGroups'],Resource='*',
             Condition={'StringEquals':{'aws:RequestedRegion':ref('AWS::Region')}}),
        dict(Effect='Allow',Action='ec2:CreateNetworkInterface',Resource=targets),
        dict(Effect='Allow',Action=['ec2:ModifyNetworkInterfaceAttribute','ec2:DeleteNetworkInterface'],
             Resource=[targets[0],targets[3]])]
    trust = dict(Effect='Allow',Action='sts:AssumeRole',Principal={'Service':'quicksight.amazonaws.com'},
                 Condition={'StringEquals':{'aws:SourceAccount':ref('AWS::AccountId')}})
    role = dict(AssumeRolePolicyDocument=dict(Version='2012-10-17',Statement=[trust]),
                Policies=[dict(PolicyName='ManageQuickInterfaces',
                               PolicyDocument=dict(Version='2012-10-17',Statement=statements))])
    resources = {
        'QuickGroup':dict(Type='AWS::EC2::SecurityGroup',Properties=dict(
            GroupDescription='QuickSight-VPC',VpcId=ref('VpcId'),
            SecurityGroupIngress=[dict(IpProtocol='tcp',FromPort=0,ToPort=65535,
                                       SourceSecurityGroupId=wh,Description='Return TCP from Redshift only')],
            SecurityGroupEgress=[dict(**port,DestinationSecurityGroupId=wh)])),
        'WarehouseIngress':dict(Type='AWS::EC2::SecurityGroupIngress',
            Properties=dict(**port,GroupId=wh,SourceSecurityGroupId=net,Description='Retail BI via QuickSight')),
        'QuickRole':dict(Type='AWS::IAM::Role',Properties=role),
        'Connection':dict(Type='AWS::QuickSight::VPCConnection',DependsOn='WarehouseIngress',
            Properties=dict(AwsAccountId=ref('AWS::AccountId'),Name=NAME,VPCConnectionId=NAME,
                            RoleArn={'Fn::GetAtt':['QuickRole','Arn']},SecurityGroupIds=[net],
                            SubnetIds=[ref('SubnetA'),ref('SubnetB')]))}
    params = {k:dict(Type='AWS::EC2::'+v+'::Id') for k,v in
              [('VpcId','VPC'),('WarehouseGroup','SecurityGroup'),('SubnetA','Subnet'),('SubnetB','Subnet')]}
    return dict(AWSTemplateFormatVersion='2010-09-09',Parameters=params,Resources=resources,
                Outputs=dict(GroupId=dict(Value=net),RoleArn=dict(Value={'Fn::GetAtt':['QuickRole','Arn']})))


def plan():
    require(json.loads(PATH.read_text(encoding='utf8'))==template(),'Review bi_network.json')
    print('BI_NETWORK_PLAN_OK 4 resources 2 AZ TCP 5439 NO_SQL')


def parameters(work, group, nets):
    require(work['securityGroupIds']==[group['GroupId']] and work['endpoint']['port']==5439
            and work['publiclyAccessible'] is False,'Check warehouse access')
    selected = []
    for n in sorted(nets,key=lambda x:x['AvailabilityZone']):
        require(n['VpcId']==group['VpcId'] and n['SubnetId'] in work['subnetIds'],'Unexpected subnet')
        if n['State']=='available' and n['AvailableIpAddressCount']>0 and all(
                s['AvailabilityZone']!=n['AvailabilityZone'] for s in selected):
            selected.append(n)
    require(len(selected)>=2,'Need two available AZs')
    return dict(VpcId=group['VpcId'],WarehouseGroup=group['GroupId'],
                SubnetA=selected[0]['SubnetId'],SubnetB=selected[1]['SubnetId'])


def check_rule(rules, peer, start=5439, end=5439):
    require(len(rules)==1,'Unexpected rule count')
    rule=rules[0]
    require((rule['IpProtocol'],rule['FromPort'],rule['ToPort'])==('tcp',start,end)
            and [p['GroupId'] for p in rule['UserIdGroupPairs']]==[peer]
            and not any(rule.get(k) for k in ('IpRanges','Ipv6Ranges','PrefixListIds')),
            'Unexpected network rule')


def verify(conn, params, outputs, warehouse, client):
    print('BI_CONNECTION',conn['Status'],conn.get('AvailabilityStatus'))
    require(conn['Status'] in ('CREATION_SUCCESSFUL','UPDATE_SUCCESSFUL')
            and conn.get('AvailabilityStatus')=='AVAILABLE','Review VPC connection status')
    require(conn['VPCId']==params['VpcId'] and conn['RoleArn']==outputs['RoleArn']
            and conn['SecurityGroupIds']==[outputs['GroupId']]
            and sorted(n['SubnetId'] for n in conn['NetworkInterfaces'])==
            sorted([params['SubnetA'],params['SubnetB']]),'Wrong connection binding')
    require(client['VpcId']==params['VpcId'] and client['GroupId']==outputs['GroupId'],
            'Wrong QuickSight group')
    check_rule(warehouse['IpPermissions'],outputs['GroupId'])
    check_rule(client['IpPermissions'],params['WarehouseGroup'],0,65535)
    check_rule(client['IpPermissionsEgress'],params['WarehouseGroup'])


def run(session, mode):
    bi.inspect(session)
    quick=session.client('quicksight')
    info=quick.describe_account_subscription(AwsAccountId=ACCOUNT)['AccountInfo']
    require(info['AccountSubscriptionStatus']=='ACCOUNT_CREATED' and info['Edition']=='ENTERPRISE'
            and info['AccountName']=='ws-retail-bi-'+ACCOUNT,'Review subscription')
    work=session.client('redshift-serverless').get_workgroup(workgroupName=bi.schema.WG)['workgroup']
    ec2=session.client('ec2')
    groups=ec2.describe_security_groups(GroupIds=work['securityGroupIds'])['SecurityGroups']
    nets=ec2.describe_subnets(SubnetIds=work['subnetIds'])['Subnets']
    params=parameters(work,groups[0],nets)
    cf=session.client('cloudformation')
    wh=cf.describe_stack_resource(StackName='ws-retail-redshift',LogicalResourceId='WarehouseSG')
    require(wh['StackResourceDetail']['PhysicalResourceId']==params['WarehouseGroup'],'Unexpected Redshift SG')
    if mode=='preview':
        require(not groups[0]['IpPermissions'],'Review existing warehouse ingress')
        try:
            quick.describe_vpc_connection(AwsAccountId=ACCOUNT,VPCConnectionId=NAME)
        except quick.exceptions.ResourceNotFoundException:
            pass
        else:
            raise RuntimeError('Connection already exists')
        print('PARAMETERS',json.dumps(params,sort_keys=True))
    else:
        stack=cf.describe_stacks(StackName=STACK)['Stacks'][0]
        actual={p['ParameterKey']:p['ParameterValue'] for p in stack['Parameters']}
        require(stack['StackStatus'] in ('CREATE_COMPLETE','UPDATE_COMPLETE')
                and actual==params,'Check deployed parameters')
        outputs={o['OutputKey']:o['OutputValue'] for o in stack['Outputs']}
        conn=quick.describe_vpc_connection(AwsAccountId=ACCOUNT,VPCConnectionId=NAME)['VPCConnection']
        client=ec2.describe_security_groups(GroupIds=[outputs['GroupId']])['SecurityGroups'][0]
        verify(conn,params,outputs,groups[0],client)
    paused(session)
    print('BI_NETWORK_'+mode.upper()+'_OK READ_ONLY NO_SQL')


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','verify'])
    action=parser.parse_args().action
    plan()
    if action!='plan':
        import boto3
        run(boto3.Session(region_name=REGION),action)
