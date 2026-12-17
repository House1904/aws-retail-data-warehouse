"""Stage exactly one verified incremental run. No workflow starts or queue calls."""
import argparse
import json
import re
from decimal import Decimal
from . import etl_b003 as etl, warehouse_b001 as wh
from .reconcile_b001 import require
from .stage_b001 import digest
from .stage_b002 import publish
from . import etl_b002 as prior

r = etl.r
TABLES = sorted(etl.COUNTS)
UUID = r'[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}'


def prepare(session, requested):
    require(session.region_name == r.REGION and
            session.client('sts').get_caller_identity()['Account'] == r.ACCOUNT, 'Wrong AWS environment')
    r.paused(session)
    db = session.client('dynamodb')
    require(r.read(db,r.SLOT) is None, 'Pipeline busy')
    row = r.read(db,r.KEY)
    require(row is not None, 'Missing ledger')
    etl.check_ledger(row)
    result = session.client('stepfunctions').describe_execution(executionArn=etl.EXEC)
    require(result['status']=='SUCCEEDED', 'Check B003 ETL status')
    run = json.loads(result['output'])['etl']['run']
    require(re.fullmatch(UUID,run) and requested in (None,run), 'Wrong B003 run')
    s3 = session.client('s3')
    report = etl.verify(s3,result)
    raw,_ = etl.fetch(s3,etl.RAW,'B003/manifest.json',32768,report['manifest_version'])
    require(digest(raw)==etl.SHA,'Raw manifest changed')
    return report


def manifests(report):
    run = report['run']
    require(re.fullmatch(UUID,run) and report['batch_id']=='B003', 'Invalid batch or run')
    files = report['files']
    require(sorted(f['table'] for f in files)==TABLES,'Wrong file set')
    out = {}
    for f in files:
        t = f['table']
        path = f'tables/{t}/batch_partition=B003/run={run}/part-00000.parquet'
        require(f['key']==path and f['rows']==etl.COUNTS[t] and f['bytes']>0,'Unexpected file')
        entry = dict(url=f's3://{etl.VALID}/{path}', mandatory=True, meta=dict(content_length=f['bytes']))
        body = json.dumps(dict(entries=[entry]),sort_keys=True).encode()
        out[t] = (f'tables/_copy/B003/{run}/{t}-{digest(body)}.json',body)
    return out


def metrics(loaded):
    values, parts = {}, []
    def add(key, expected, source, expr='COUNT(*)'):
        values[key] = expected
        parts.append(f"SELECT CAST('{key}' AS VARCHAR(64)) AS metric_name, "
                     f"CAST(({expr}) AS BIGINT) AS metric_val FROM {source}")
    add('audit_total',2,'audit.batch_commit')
    add('audit_b001',1,"audit.batch_commit WHERE batch_id='B001' AND sequence_no=1 "
        f"AND manifest_sha256='{wh.SHA}' AND source_rows=176124 AND effective_date=DATE '2019-01-01'")
    add('audit_b002',1,"audit.batch_commit WHERE batch_id='B002' AND sequence_no=2 "
        f"AND manifest_sha256='{prior.SHA}' AND source_rows=41773 AND effective_date=DATE '2023-01-01'")
    for t,n in wh.SRC.items():
        add('base_'+t,n,f"stg.{t} WHERE batch_id='B001'")
        add('prior_'+t,prior.COUNTS.get(t,0),f"stg.{t} WHERE batch_id='B002'")
        add('total_'+t,n+prior.COUNTS.get(t,0)+(etl.COUNTS.get(t,0) if loaded else 0),f'stg.{t}')
    keys = dict(customer_visit='visit_id',event='event_id',sales='sales_id',
                sales_detail='sales_id,product_id',weather_store='weather_id')
    for t,n in etl.COUNTS.items():
        source = f"stg.{t} WHERE batch_id='B003'"
        add(t,n if loaded else 0,source)
        add('unique_'+t,wh.SRC[t]+prior.COUNTS[t]+(n if loaded else 0),
            f'(SELECT DISTINCT {keys[t]} FROM stg.{t}) u')
    add('units',21512 if loaded else 0,"stg.sales_detail WHERE batch_id='B003'",'COALESCE(SUM(quantity),0)')
    # B003 contains no product snapshot. Use the B001 product master for this demo.
    source = """stg.sales_detail d JOIN stg.product p ON p.product_id=d.product_id AND p.batch_id='B001'
                JOIN stg.sales h ON h.sales_id=d.sales_id AND h.batch_id=d.batch_id
                JOIN stg.customer_visit v ON v.visit_id=h.visit_id AND v.batch_id=d.batch_id
                WHERE d.batch_id='B003'"""
    add('matched_lines',10799 if loaded else 0,source)
    add('cents',134182750 if loaded else 0,source,'COALESCE(SUM(d.quantity*p.price),0)*100')
    for batch,units,cents in [('B001',86786,537502724),('B002',20972,131185156)]:
        add(batch+'_units',units,f"stg.sales_detail WHERE batch_id='{batch}'",'SUM(quantity)')
        add(batch+'_cents',cents,source.replace("d.batch_id='B003'",f"d.batch_id='{batch}'"),
            'SUM(d.quantity*p.price)*100')
    return values,' UNION ALL '.join(parts)


def guard(loaded):
    expected,query = metrics(loaded)
    cases = ' '.join(f"WHEN '{k}' THEN {v}" for k,v in expected.items())
    return ('INSERT INTO ws_b003_guard SELECT CASE WHEN metric_val=CASE metric_name '+cases+
            ' END THEN 1 ELSE NULL END FROM ('+query+') measured')


def statements(plan):
    sql = ['LOCK TABLE '+', '.join(['audit.batch_commit']+['stg.'+t for t in sorted(wh.SRC)]),
           'CREATE TEMP TABLE ws_b003_guard (ok INTEGER NOT NULL)',guard(False)]
    for t in TABLES:
        sql.append(f"COPY stg.{t} FROM 's3://{etl.VALID}/{plan[t][0]}' IAM_ROLE default FORMAT AS PARQUET MANIFEST")
    return sql+[guard(True)]


def measure(api,conn):
    rows = wh.query(api,conn,metrics(True)[1])
    return {k['stringValue']:v['longValue'] for k,v in rows}


def load(action,api,conn,s3,plan):
    require(action in ('apply','verify'),'Bad action')
    expected = metrics(True)[0]
    current = measure(api,conn)
    if action=='apply' and current!=expected:
        require(current==metrics(False)[0],'Unexpected staging or audit. Inspect before retrying.')
        publish(s3,plan)
        sid = api.batch_execute_statement(**conn,Sqls=statements(plan),StatementName='ws-stage-b003')['Id']
        wh.db.wait(api,sid)
        print('COPY_B003_FINISHED')
        current = measure(api,conn)
    elif action=='apply':
        print('B003_ALREADY_STAGED verification only')
    require(current==expected, 'Mismatch '+str({k:(current.get(k),v) for k,v in expected.items()
                                              if current.get(k)!=v}))
    print('STAGING_B003_OK 42248 rows,',current['units'],'units,',Decimal(current['cents'])/100,'revenue')


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['preview','apply','verify'])
    parser.add_argument('--run')
    args=parser.parse_args()
    if args.action=='apply' and not args.run:
        parser.error('apply requires --run from preview')
    import boto3
    session=boto3.Session(region_name=r.REGION)
    report=prepare(session,args.run)
    plan=manifests(report)
    for t in TABLES:
        print(t,etl.COUNTS[t])
    print('STAGING_B003_PLAN_OK',report['run'],'5 files, 42248 rows')
    if args.action!='preview':
        conn=wh.db.connection(session.client('redshift-serverless'))
        load(args.action,session.client('redshift-data'),conn,session.client('s3'),plan)


if __name__=='__main__':
    main()
