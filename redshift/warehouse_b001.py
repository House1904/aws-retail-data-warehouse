"""Initial warehouse build only. Use probe before apply."""
import argparse
from pathlib import Path
import re

if __package__:
    from . import dimensions as dim, stage_b001 as stage, setup_schema as db
else:
    import dimensions as dim, stage_b001 as stage, setup_schema as db

FACTS = dict(customer_visit=20650, sales=43393, event_performance=2880, weather_impact=87660)
TABLES = {'dim_'+k:v for k,v in dim.COUNTS.items()} | {'fact_'+k:v for k,v in FACTS.items()}
SRC = dict(customer=6000, customer_visit=20650, employee=784, event=2880, payment_method=5,
           product=100, sales=14512, sales_detail=43393, schedule=80, store=60, weather_store=87660)
REF = stage.REF
SHA = REF['manifest_sha256']
if REF['batch'] != 'B001' or not re.fullmatch('[a-f0-9]{64}',SHA) or REF['rows'] != sum(SRC.values()):
    raise ValueError('Check B001 reference')


def metrics():
    checks = {}
    def add(label, value, expr, source):
        checks[label] = (value, f"SELECT CAST('{label}' AS VARCHAR(64)) AS metric_name, "
                               f"CAST(({expr}) AS BIGINT) AS metric_val FROM {source}")
    for name, n in TABLES.items():
        add(name,n,'COUNT(*)','dw.'+name)
    for name, n in dim.COUNTS.items():
        k = dict(date='date_key',time='time_key',weather='weather_condition').get(name,name+'_id')
        add('unique_'+name,n,'COUNT(DISTINCT '+k+')','dw.dim_'+name)
    for name, cols in dict(customer_visit='visit_id',sales='sales_id,product_id',
                           event_performance='event_key,store_key',weather_impact='store_key,date_key').items():
        add('unique_'+name, FACTS[name], 'COUNT(*)', f'(SELECT DISTINCT {cols} FROM dw.fact_{name}) u')
    add('bad_visits',0,'COUNT(*)','dw.fact_customer_visit WHERE visit_duration_minutes<0')
    add('bad_sales',0,'COUNT(*)','dw.fact_sales WHERE quantity<=0 OR unit_price<=0 OR revenue<>quantity*unit_price')
    add('bills',14512,'COUNT(DISTINCT sales_id)','dw.fact_sales')
    add('units',86786,'SUM(quantity)','dw.fact_sales')
    add('cents',537502724,'SUM(CAST(revenue*100 AS BIGINT))','dw.fact_sales')
    for label, table, totals in [('events','event_performance',(4000,2787,16622,101500150)),
                                 ('weather','weather_impact',(20650,14512,86786,537502724))]:
        for field,value in zip(('total_visits','total_transactions','total_quantity','total_revenue'),totals):
            expr = 'CAST(total_revenue*100 AS BIGINT)' if field=='total_revenue' else field
            add(label+'_'+field,value,'SUM('+expr+')','dw.fact_'+table)
    add('new_customers_by_event',2105,'SUM(new_customer_count)','dw.fact_event_performance')
    add('duration_sample',1,'COUNT(*)',"""dw.fact_weather_impact w JOIN dw.dim_store s
        ON w.store_key=s.store_key WHERE s.store_id=38 AND w.date_key=20220419
        AND w.avg_visit_duration_minutes=66.00""")
    return {k:v[0] for k,v in checks.items()}, ' UNION ALL '.join(v[1] for v in checks.values())


def guard():
    expected,query = metrics()
    cases = ' '.join(f"WHEN '{k}' THEN {v}" for k,v in expected.items())
    return ("INSERT INTO ws_dim_guard SELECT CASE WHEN metric_val=CASE metric_name "+cases+
            " END THEN 1 ELSE NULL END FROM ("+query+") results_src")


def plan(probe=True):
    sql = ['CREATE TEMP TABLE ws_dim_guard (ok INTEGER NOT NULL)']
    if probe:
        ddl,_ = db.plan(db.DDL.read_text())
        for t in TABLES:
            start = 'CREATE TABLE IF NOT EXISTS dw.'+t+' ('
            definition = next(s for s in ddl if s.startswith(start))
            sql.append(definition.replace(start,'CREATE TEMP TABLE ws66_'+t+' (',1).removesuffix(' DISTSTYLE AUTO'))
    else:
        sql.insert(0,'LOCK TABLE '+', '.join(['audit.batch_commit']+['dw.'+t for t in TABLES]+['stg.'+t for t in SRC]))
        sql.append('INSERT INTO ws_dim_guard SELECT CASE WHEN COUNT(*)=0 THEN 1 ELSE NULL END FROM ('+
                   ' UNION ALL '.join('SELECT 1 AS occupied FROM dw.'+t for t in TABLES)+') existing_rows')
    sql.append(stage.guard(stage.target(SRC)).replace('ws_b001_guard','ws_dim_guard'))
    # The initial build always starts empty. No current versions exist to close.
    sql.extend(s for s in dim.dimensions('B001') if not s.startswith('UPDATE '))
    facts = Path(__file__).with_name('03_facts_b001.sql').read_text()
    sql.extend(q.strip() for q in facts.split(';') if q.strip())
    sql.append(guard())
    if probe:
        sql.append(metrics()[1])
        sql = [s.replace('dw.', 'ws66_') for s in sql]
        if any(re.search(r'\bdw\.|DISTSTYLE AUTO|(?:INSERT INTO|UPDATE|DELETE FROM) (?:stg|audit)\.',s,re.I) for s in sql):
            raise ValueError('Unexpected probe target')
    else:
        sql.append(f"""INSERT INTO audit.batch_commit
          (batch_id,manifest_sha256,sequence_no,effective_date,source_rows,committed_at)
          VALUES ('B001','{SHA}',1,DATE '2019-01-01',176124,GETDATE())""")
    if len(sql)>40 or sum(len(s.encode()) for s in sql)>95000:
        raise ValueError('Batch too large')
    return sql


def query(api, conn, sql):
    sid = api.execute_statement(**conn,Sql=sql)['Id']
    db.wait(api,sid)
    return api.get_statement_result(Id=sid)['Records']


def validate(rows):
    actual = {k['stringValue']:v.get('longValue') for k,v in rows}
    expected,_ = metrics()
    for t in TABLES:
        print(t, actual.get(t))
    bad = {k:(actual.get(k),v) for k,v in expected.items() if actual.get(k)!=v}
    if bad:
        raise RuntimeError(bad)
    print('units',actual['units'],'revenue_cents',actual['cents'])


def audit(api,conn):
    rows = query(api,conn,"""SELECT batch_id,manifest_sha256,sequence_no,source_rows,
        CAST(effective_date AS VARCHAR(10)) FROM audit.batch_commit LIMIT 2""")
    if not rows:
        return False
    if len(rows)!=1 or [next(iter(cell.values())) for cell in rows[0]] != ['B001',SHA,1,176124,'2019-01-01']:
        raise RuntimeError('Conflicting audit or warehouse already advanced beyond B001')
    return True


def run(action,api,conn):
    if action not in ('probe','apply','verify'):
        raise ValueError('Unknown action')
    committed = audit(api,conn)
    if action == 'verify' and not committed:
        raise RuntimeError('B001 not committed')
    if not committed:
        probe = action=='probe'
        sql = plan(probe)
        sid = api.batch_execute_statement(**conn,Sqls=sql,StatementName='ws-b001-'+action)['Id']
        db.wait(api,sid)
        if probe:
            last = api.describe_statement(Id=sid)['SubStatements'][-1]['Id']
            validate(api.get_statement_result(Id=last)['Records'])
            print('WAREHOUSE_PROBE_OK')
            return
        if not audit(api,conn):
            raise RuntimeError('Missing B001 audit')
        print('B001_COMMITTED')
    else:
        print('B001_ALREADY_COMMITTED — verification only')
    validate(query(api,conn,metrics()[1]))
    print('WAREHOUSE_B001_OK')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview','probe','apply','verify'])
    args = parser.parse_args()
    if args.action=='preview':
        print('WAREHOUSE_PLAN_OK',len(plan()),'probe statements,',len(plan(False)),'apply statements')
        return
    import boto3
    session = boto3.Session(region_name='ap-southeast-1')
    run(args.action,session.client('redshift-data'),db.connection(session.client('redshift-serverless')))


if __name__=='__main__':
    main()
