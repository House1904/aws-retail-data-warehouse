"""Inspect private network metadata. No subscription, SQL or security group changes."""
import argparse
import sqlite3
from redshift import setup_schema as schema
from redshift.reconcile_b001 import ACCOUNT, REGION, require, paused


def plan():
    _, tables = schema.plan(schema.DDL.read_text(encoding='utf8'))
    sql = schema.DDL.with_name('bi_sales.sql').read_text(encoding='utf8').strip()
    require(sql.startswith('SELECT') and ';' not in sql, 'Review dataset SQL')
    db = sqlite3.connect(':memory:')
    try:
        db.execute("ATTACH DATABASE ':memory:' AS dw")
        for name in ('dw.fact_sales','dw.dim_product','dw.dim_store','dw.dim_date'):
            db.execute('CREATE TABLE '+name+' ('+', '.join(tables[name])+')')
        fields = [col[0] for col in db.execute(sql).description]
        require(fields == ['sales_id','visit_id','sale_date','store_id','store_location',
                           'product_id','product_name','main_ingredient','units','revenue',
                           'source_batch'], 'Unexpected dataset columns')
        db.execute("INSERT INTO dw.dim_date(date_key,full_date) VALUES (1,'2026-01-01')")
        db.execute("INSERT INTO dw.dim_store(store_key,store_id) VALUES (1,1)")
        db.execute("INSERT INTO dw.dim_product(product_key,product_id,product_name,is_current) VALUES (3,5,'old',0),(4,5,'new',1)")
        db.execute("INSERT INTO dw.fact_sales(sales_id,date_key,store_key,product_key,quantity,revenue) VALUES (1,1,1,3,2,12),(1,1,1,4,1,8)")
        require(sorted((r[6],r[8],r[9]) for r in db.execute(sql)) ==
                [('new',1,8),('old',2,12)], 'Historical product mismatch')
    finally:
        db.close()
    print('BI_PLAN_OK 11 fields SCD2_FIXTURE_OK NO_AWS_SQL')


def inspect(session):
    require(session.region_name==REGION and session.client('sts').get_caller_identity()['Account']==ACCOUNT,
            'Check region/account')
    paused(session)
    work = session.client('redshift-serverless').get_workgroup(workgroupName=schema.WG)['workgroup']
    config = {x['parameterKey'].lower():x['parameterValue'] for x in work['configParameters']}
    require(work['namespaceName']==schema.NS and work['status']=='AVAILABLE'
            and work['publiclyAccessible'] is False and config.get('require_ssl','').lower()=='true',
            'Review private Redshift and SSL')
    ec2 = session.client('ec2')
    groups = ec2.describe_security_groups(GroupIds=work['securityGroupIds'])['SecurityGroups']
    nets = ec2.describe_subnets(SubnetIds=work['subnetIds'])['Subnets']
    require(groups and nets and len({i['VpcId'] for i in nets+groups})==1,'Unexpected VPC')
    print('REDSHIFT_PRIVATE_SSL port',work['endpoint']['port'])
    for sg in groups:
        print('WAREHOUSE_SG',sg['GroupId'],'inbound_rules',len(sg['IpPermissions']))
    for net in sorted(nets,key=lambda n:n['AvailabilityZone']):
        print('SUBNET',net['SubnetId'],net['AvailabilityZone'],net['State'],
              'free_ips',net['AvailableIpAddressCount'])
    vpc = nets[0]['VpcId']
    for key in ('enableDnsSupport','enableDnsHostnames'):
        result = ec2.describe_vpc_attribute(VpcId=vpc,Attribute=key)
        print(key,result[key[0].upper()+key[1:]]['Value'])
    quick = session.client('quicksight')
    try:
        info = quick.describe_account_subscription(AwsAccountId=ACCOUNT)['AccountInfo']
        print('QUICK_SUBSCRIPTION',info.get('Edition'),info.get('AccountSubscriptionStatus'))
    except quick.exceptions.ResourceNotFoundException:
        print('QUICK_SUBSCRIPTION NOT_FOUND')
    paused(session)
    print('BI_INVENTORY_OK READ_ONLY NO_SIGNUP NO_AWS_SQL')


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','audit'])
    args=parser.parse_args()
    plan()
    if args.action=='audit':
        import boto3
        inspect(boto3.Session(region_name=REGION))
