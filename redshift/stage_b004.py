"""Stage exactly one verified incremental run. No workflow starts or queue calls."""
import argparse
import json
import re
from . import etl_b004 as etl, warehouse_b001 as wh
from .reconcile_b001 import require
from .stage_b001 import digest
from .stage_b002 import publish
from . import etl_b002 as prior, etl_b003 as third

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
    require(result['status']=='SUCCEEDED', 'Check B004 ETL status')
    run = json.loads(result['output'])['etl']['run']
    require(re.fullmatch(UUID,run) and requested in (None,run), 'Wrong B004 run')
    s3 = session.client('s3')
    report = etl.verify(s3,result)
    raw,_ = etl.fetch(s3,etl.RAW,'B004/manifest.json',32768,report['manifest_version'])
    require(digest(raw)==etl.SHA,'Raw manifest changed')
    return report


def manifests(report):
    run = report['run']
    require(re.fullmatch(UUID,run) and report['batch_id']=='B004', 'Invalid batch or run')
    files = report['files']
    require(sorted(f['table'] for f in files)==TABLES,'Wrong file set')
    out = {}
    for f in files:
        t = f['table']
        path = f'tables/{t}/batch_partition=B004/run={run}/part-00000.parquet'
        require(f['key']==path and f['rows']==etl.COUNTS[t] and f['bytes']>0,'Unexpected file')
        entry = dict(url=f's3://{etl.VALID}/{path}', mandatory=True, meta=dict(content_length=f['bytes']))
        body = json.dumps(dict(entries=[entry]),sort_keys=True).encode()
        out[t] = (f'tables/_copy/B004/{run}/{t}-{digest(body)}.json',body)
    return out


def metrics(loaded):
    values, parts = {}, []
    def add(key, expected, source, expr='COUNT(*)'):
        values[key] = expected
        parts.append(f"SELECT CAST('{key}' AS VARCHAR(64)) AS metric_name, "
                     f"CAST(({expr}) AS BIGINT) AS metric_val FROM {source}")
    history = [
        ('B001',wh.SHA,wh.SRC,'2019-01-01'),
        ('B002',prior.SHA,prior.COUNTS,'2023-01-01'),
        ('B003',third.SHA,third.COUNTS,'2024-01-01'),
    ]
    add('audit_total',3,'audit.batch_commit')
    for seq,(batch,sha,counts,date) in enumerate(history,1):
        add('audit_'+batch,1,f"audit.batch_commit WHERE batch_id='{batch}' AND sequence_no={seq} "
            f"AND manifest_sha256='{sha}' AND source_rows={sum(counts.values())} AND effective_date=DATE '{date}'")
        for t in wh.SRC:
            add(batch+'_'+t,counts.get(t,0),f"stg.{t} WHERE batch_id='{batch}'")
    for t in wh.SRC:
        n=sum(counts.get(t,0) for _,_,counts,_ in history)
        add('total_'+t,n+(etl.COUNTS.get(t,0) if loaded else 0),f'stg.{t}')
    # Verify both snapshots. The business keys intentionally repeat across batches.
    checks = {
        'customer': ("customer_id=1 AND full_name='Allison Hill' AND age=55 AND gender='Female' "
                     "AND location='Halifax' AND customer_membership=", "'Silver'", "'Platinum'"),
        'employee': ("employee_id=1 AND employee_name='Jennifer Graham' AND age=32 AND gender='Female' "
                     "AND store_id=1 AND schedule_id=", "21", "1"),
        'product': ("product_id=1 AND product_name='Mood Enhancer with Magnesium' "
                    "AND main_ingredient='Magnesium' AND price=", "19.44", "20.44"),
    }
    for t,(predicate,original,changed) in checks.items():
        add('original_'+t,1,f"stg.{t} WHERE batch_id='B001' AND "+predicate+original)
        add(t,int(loaded),f"stg.{t} WHERE batch_id='B004' AND "+predicate+changed)
    # Historical revenue uses the initial price, including after B004 arrives.
    add('units',129270,'stg.sales_detail','SUM(quantity)')
    add('cents',802870630,"stg.sales_detail d JOIN stg.product p "
        "ON p.product_id=d.product_id AND p.batch_id='B001'",'SUM(d.quantity*p.price)*100')
    return values,' UNION ALL '.join(parts)


def guard(loaded):
    expected,query = metrics(loaded)
    cases = ' '.join(f"WHEN '{k}' THEN {v}" for k,v in expected.items())
    return ('INSERT INTO ws_b004_guard SELECT CASE WHEN metric_val=CASE metric_name '+cases+
            ' END THEN 1 ELSE NULL END FROM ('+query+') measured')


def statements(plan):
    sql = ['LOCK TABLE '+', '.join(['audit.batch_commit']+['stg.'+t for t in sorted(wh.SRC)]),
           'CREATE TEMP TABLE ws_b004_guard (ok INTEGER NOT NULL)',guard(False)]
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
        sid = api.batch_execute_statement(**conn,Sqls=statements(plan),StatementName='ws-stage-b004')['Id']
        wh.db.wait(api,sid)
        print('COPY_B004_FINISHED')
        current = measure(api,conn)
    elif action=='apply':
        print('B004_ALREADY_STAGED verification only')
    require(current==expected, 'Mismatch '+str({k:(current.get(k),v) for k,v in expected.items()
                                              if current.get(k)!=v}))
    print('STAGING_B004_OK 3 rows, 260148 total staging rows')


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
    print('STAGING_B004_PLAN_OK',report['run'],'3 files, 3 rows')
    if args.action!='preview':
        conn=wh.db.connection(session.client('redshift-serverless'))
        load(args.action,session.client('redshift-data'),conn,session.client('s3'),plan)


if __name__=='__main__':
    main()
