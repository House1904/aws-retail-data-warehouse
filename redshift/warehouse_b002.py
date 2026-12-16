"""Incremental 2023 load for the fixed B002 demo. Keep all other writers paused."""
import argparse
from pathlib import Path
from . import stage_b002 as stage, warehouse_b001 as base
from .reconcile_b001 import require

r = stage.r
SHA = stage.etl.SHA
TARGETS = ('dim_event', 'fact_customer_visit', 'fact_sales', 'fact_event_performance', 'fact_weather_impact')
ADDED = (720, 5063, 10549, 720, 21900)
TOTALS = (3600, 25713, 53942, 3600, 109560)
COLUMNS = 'event_id,store_id,event_name,start_date,finish_date,event_duration_days,last_batch_id,updated_at'


def metrics():
    expected, selects = {}, []
    def add(name, value, source, expr='COUNT(*)'):
        expected[name] = value
        selects.append(f"SELECT CAST('{name}' AS VARCHAR(64)) AS metric_name, "
                       f"CAST(({expr}) AS BIGINT) AS metric_val FROM {source}")
    keys = ('event_id','visit_id','sales_id,product_id','event_key,store_key','store_key,date_key')
    for t,n,inc,key in zip(TARGETS,TOTALS,ADDED,keys):
        add(t,n,'dw.'+t)
        add('added_'+t,inc,f"dw.{t} WHERE last_batch_id='B002'")
        add('base_'+t,n-inc,f"dw.{t} WHERE last_batch_id='B001'")
        add('unique_'+t,n,f'(SELECT DISTINCT {key} FROM dw.{t}) u')
    add('event_keys',3600,'dw.dim_event','COUNT(DISTINCT event_key)')
    add('bad_duration',0,'dw.fact_customer_visit WHERE visit_duration_minutes<0')
    add('bad_sales',0,'dw.fact_sales WHERE quantity<=0 OR unit_price<=0 OR revenue<>quantity*unit_price')
    for label,where,totals in [('all','',(18053,107758,668687880)),
                                ('inc'," WHERE last_batch_id='B002'",(3541,20972,131185156))]:
        for field,val,expr in zip(('bills','units','cents'),totals,
                ('COUNT(DISTINCT sales_id)','SUM(quantity)','SUM(CAST(revenue*100 AS BIGINT))')):
            add(label+'_'+field,val,'dw.fact_sales'+where,expr)
    for t,values in [('event_performance',(986,705,4077,26596079)),
                     ('weather_impact',(5063,3541,20972,131185156))]:
        for col,n in zip(('total_visits','total_transactions','total_quantity','total_revenue'),values):
            expr = 'CAST(total_revenue*100 AS BIGINT)' if col=='total_revenue' else col
            add(t+'_'+col,n,f"dw.fact_{t} WHERE last_batch_id='B002'",f'SUM({expr})')
    add('new_customers_2023',389,"dw.fact_event_performance WHERE last_batch_id='B002'",'SUM(new_customer_count)')
    return expected, ' UNION ALL '.join(selects)


def guard():
    expected,query = metrics()
    cases = ' '.join(f"WHEN '{k}' THEN {v}" for k,v in expected.items())
    return ('INSERT INTO ws_dim_guard SELECT CASE WHEN metric_val=CASE metric_name '+cases+
            ' END THEN 1 ELSE NULL END FROM ('+query+') measured')


def plan(probe=True):
    sql = []
    if not probe:
        tables = ['audit.batch_commit']+['dw.'+t for t in base.TABLES]+['stg.'+t for t in sorted(base.SRC)]
        sql.append('LOCK TABLE '+', '.join(tables))
    sql += ['CREATE TEMP TABLE ws_dim_guard (ok INTEGER NOT NULL)',
            'CREATE TEMP TABLE ws_b002_guard (ok INTEGER NOT NULL)',
            stage.guard(True),base.guard()]
    # This demo has disjoint years, event IDs and weather days. Reject corrections.
    sql.append("""INSERT INTO ws_dim_guard SELECT CASE WHEN COUNT(*)=0 THEN 1 ELSE NULL END FROM (
      SELECT event_id AS bad_key FROM stg.event WHERE batch_id='B002'
        AND (finish_date<start_date OR start_date<DATE '2023-01-01' OR finish_date>=DATE '2024-01-01')
      UNION ALL SELECT event_id FROM dw.dim_event WHERE finish_date>=DATE '2023-01-01'
      UNION ALL SELECT visit_id FROM stg.customer_visit WHERE batch_id='B002'
        AND (visit_date<DATE '2023-01-01' OR visit_date>=DATE '2024-01-01')
      UNION ALL SELECT weather_id FROM stg.weather_store WHERE batch_id='B002'
        AND (weather_date<DATE '2023-01-01' OR weather_date>=DATE '2024-01-01')
    ) invalid_dates""")
    if probe:
        sql.extend(f'CREATE TEMP TABLE ws75_{t} AS SELECT * FROM dw.{t}' for t in TARGETS)
    # CTAS has no IDENTITY. Negative keys exist only in temporary copies.
    col = 'event_key,' if probe else ''
    key = '-ROW_NUMBER() OVER (ORDER BY event_id),' if probe else ''
    work = [f"""INSERT INTO dw.dim_event ({col}{COLUMNS})
        SELECT {key}event_id,store_id,event_name,start_date,finish_date,finish_date-start_date+1,'B002',GETDATE()
        FROM stg.event WHERE batch_id='B002'"""]
    text = Path(__file__).with_name('04_facts_b002.sql').read_text()
    work.extend(q.strip() for q in text.split(';') if q.strip())
    work.append(guard())
    if probe:
        work.append(metrics()[1])
        for t in TARGETS:
            work = [q.replace('dw.'+t,'ws75_'+t) for q in work]
        require(all(q.startswith(('INSERT INTO ws','CREATE TEMP TABLE ws','SELECT ')) for q in sql+work),
                'Unexpected rehearsal target')
    else:
        work.append(f"""INSERT INTO audit.batch_commit
            (batch_id,manifest_sha256,sequence_no,effective_date,source_rows,committed_at)
            VALUES ('B002','{SHA}',2,DATE '2023-01-01',41773,GETDATE())""")
    sql.extend(work)
    require(len(sql)<=40 and sum(len(q.encode()) for q in sql)<95000,'Batch too large')
    return sql


def committed(api,conn):
    rows=base.query(api,conn,"""SELECT batch_id,manifest_sha256,sequence_no,source_rows,
        CAST(effective_date AS VARCHAR(10)) FROM audit.batch_commit ORDER BY sequence_no LIMIT 3""")
    actual=[[next(iter(cell.values())) for cell in row] for row in rows]
    first=['B001',base.SHA,1,176124,'2019-01-01']
    second=['B002',SHA,2,41773,'2023-01-01']
    require(actual in ([first],[first,second]),'Unexpected audit history')
    return len(rows)==2


def validate(rows):
    got={k['stringValue']:v.get('longValue') for k,v in rows}
    expected,_=metrics()
    bad={k:(got.get(k),v) for k,v in expected.items() if got.get(k)!=v}
    require(not bad and len(rows)==len(expected), 'Mismatch '+str(bad))
    for t in TARGETS:
        print(t,got[t],'+',got['added_'+t])
    print('bills',got['all_bills'],'units',got['all_units'],'revenue_cents',got['all_cents'])
    print('new_customers_2023',got['new_customers_2023'])


def run(action,api,conn):
    require(action in ('probe','apply','verify'),'Unknown action')
    if committed(api,conn):
        print('B002_ALREADY_COMMITTED verification only')
    else:
        require(action!='verify','B002 not committed')
        probe=action=='probe'
        sid=api.batch_execute_statement(**conn,Sqls=plan(probe),StatementName='ws-b002-'+action)['Id']
        base.db.wait(api,sid)
        if probe:
            last=api.describe_statement(Id=sid)['SubStatements'][-1]['Id']
            validate(api.get_statement_result(Id=last)['Records'])
            print('WAREHOUSE_B002_PROBE_OK')
            return
        require(committed(api,conn),'Missing B002 audit')
        print('B002_COMMITTED')
    validate(base.query(api,conn,metrics()[1]))
    print('WAREHOUSE_B002_OK')


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['preview','probe','apply','verify'])
    action=parser.parse_args().action
    if action=='preview':
        print('WAREHOUSE_B002_PLAN_OK',len(plan()),'probe statements,',len(plan(False)),'apply statements')
        return
    import boto3
    session=boto3.Session(region_name=r.REGION)
    require(session.client('sts').get_caller_identity()['Account']==r.ACCOUNT,'Wrong account')
    if action!='verify':
        r.paused(session)
        db=session.client('dynamodb')
        require(r.read(db,r.SLOT) is None,'Pipeline busy')
        row=r.read(db,r.KEY)
        require(row is not None,'Missing ledger')
        r.check(row)
    conn=base.db.connection(session.client('redshift-serverless'))
    run(action,session.client('redshift-data'),conn)


if __name__=='__main__':
    main()
