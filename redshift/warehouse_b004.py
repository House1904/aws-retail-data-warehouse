"""B004 only. Close and insert three dimension versions in one audited batch."""
import argparse
from . import stage_b004 as stage, warehouse_b003 as prior, warehouse_b001 as base
from .reconcile_b001 import require

r = stage.r
SHA = stage.etl.SHA
REASONS = dict(customer='customer_membership', employee='schedule_key', product='price')


def metrics():
    expected, queries = {}, []

    def add(name, n, source, expr='COUNT(*)'):
        expected[name] = n
        queries.append(f"SELECT CAST('{name}' AS VARCHAR(64)) AS metric_name, "
                       f"CAST(({expr}) AS BIGINT) AS metric_val FROM {source}")

    for t,reason in REASONS.items():
        table = 'dw.dim_'+t
        n = base.dim.COUNTS[t]
        add(t,n+1,table)
        add(t+'_keys',n+1,table,f'COUNT(DISTINCT {t}_key)')
        add(t+'_current',n,table+' WHERE is_current')
        add(t+'_ids',n,table+' WHERE is_current',f'COUNT(DISTINCT {t}_id)')
        # Compare every historical attribute and the new version with its own snapshot.
        for batch in ('B001','B004'):
            src = base.dim.source(t,batch,'dw.dim_')
            same = ' AND '.join(f'd.{c}=s.{c}' for c in base.dim.TYPE2[t].split())
            match = f"{table} d JOIN {src} ON d.{t}_id=s.{t}_id WHERE {same} AND d.version_batch_id='{batch}'"
            if batch=='B001':
                match += f""" AND d.valid_from=DATE '2019-01-01' AND d.change_reason='Initial'
                    AND ((d.{t}_id=1 AND NOT d.is_current AND d.valid_to=DATE '2025-01-01'
                    AND d.last_batch_id='B004') OR (d.{t}_id<>1 AND d.is_current
                    AND d.valid_to=DATE '9999-12-31' AND d.last_batch_id='B001'))"""
                add(t+'_history',n,match,f'COUNT(DISTINCT d.{t}_id)')
            else:
                add(t+'_new',1,match+f""" AND d.{t}_id=1 AND d.is_current AND d.last_batch_id='B004'
                    AND d.valid_from=DATE '2025-01-01' AND d.valid_to=DATE '9999-12-31'
                    AND d.change_reason='{reason}'""")
    for t,n in zip(prior.TARGETS,prior.TOTALS):
        add(t,n,'dw.'+t)
    add('visits_linked',30889,"""dw.fact_customer_visit f
        JOIN stg.customer_visit v ON v.visit_id=f.visit_id AND v.batch_id=f.last_batch_id
        JOIN dw.dim_customer c ON c.customer_key=f.customer_key AND c.customer_id=v.customer_id
        JOIN dw.dim_date d ON d.date_key=f.date_key AND d.full_date=v.visit_date
        WHERE d.full_date>=c.valid_from AND d.full_date<c.valid_to""")
    add('sales_linked',64741,"""dw.fact_sales f
        JOIN dw.fact_customer_visit v ON v.visit_id=f.visit_id AND v.customer_key=f.customer_key
          AND v.date_key=f.date_key AND v.store_key=f.store_key
        JOIN stg.sales h ON h.sales_id=f.sales_id AND h.batch_id=f.last_batch_id AND h.visit_id=f.visit_id
        JOIN dw.dim_employee e ON e.employee_key=f.employee_key AND e.employee_id=h.employee_id
        JOIN dw.dim_product p ON p.product_key=f.product_key AND p.product_id=f.product_id
        JOIN dw.dim_date d ON d.date_key=f.date_key
        WHERE d.full_date>=e.valid_from AND d.full_date<e.valid_to
          AND d.full_date>=p.valid_from AND d.full_date<p.valid_to
          AND f.unit_price=p.price AND f.revenue=f.quantity*p.price""")
    add('bills',21646,'dw.fact_sales','COUNT(DISTINCT sales_id)')
    add('units',129270,'dw.fact_sales','SUM(quantity)')
    add('cents',802870630,'dw.fact_sales','SUM(CAST(revenue*100 AS BIGINT))')
    return expected,' UNION ALL '.join(queries)


def plan(probe=True):
    sql = []
    if not probe:
        tables = ['audit.batch_commit']+['dw.'+t for t in base.TABLES]+['stg.'+t for t in sorted(base.SRC)]
        sql.append('LOCK TABLE '+', '.join(tables))
    sql += ['CREATE TEMP TABLE ws_dim_guard (ok INTEGER NOT NULL)',
            'CREATE TEMP TABLE ws_b004_guard (ok INTEGER NOT NULL)',stage.guard(True),prior.guard()]
    work = base.dim.dimensions('B004')
    expected,query = metrics()
    cases = ' '.join(f"WHEN '{k}' THEN {v}" for k,v in expected.items())
    work.append('INSERT INTO ws_dim_guard SELECT CASE WHEN metric_val=CASE metric_name '+cases+
                ' END THEN 1 ELSE NULL END FROM ('+query+') measured')
    if probe:
        work.append(query)
        for t in REASONS:
            dest = 'ws84_'+t
            sql.append(f'CREATE TEMP TABLE {dest} AS SELECT * FROM dw.dim_{t}')
            work = [q.replace('dw.dim_'+t,dest).replace('dim_'+t+'.',dest+'.') for q in work]
            # CTAS does not copy IDENTITY. Each verified input has exactly one row.
            inserts = [i for i,q in enumerate(work) if q.startswith('INSERT INTO '+dest+' (')]
            require(len(inserts)==1,'Check probe INSERT')
            i = inserts[0]
            work[i] = work[i].replace(dest+' (',dest+f' ({t}_key,',1).replace('SELECT s.', 'SELECT -1,s.',1)
        require(all(q.startswith(('INSERT INTO ws','UPDATE ws84_','SELECT ')) for q in work),
                'Unexpected probe write')
    else:
        work.append(f"""INSERT INTO audit.batch_commit
            (batch_id,manifest_sha256,sequence_no,effective_date,source_rows,committed_at)
            VALUES ('B004','{SHA}',4,DATE '2025-01-01',3,GETDATE())""")
    sql.extend(work)
    require(len(sql)<=40 and sum(len(q.encode()) for q in sql)<95000,'Batch too large')
    return sql


def committed(api,conn):
    rows=base.query(api,conn,"""SELECT batch_id,manifest_sha256,sequence_no,source_rows,
        CAST(effective_date AS VARCHAR(10)) FROM audit.batch_commit ORDER BY sequence_no LIMIT 5""")
    actual=[[next(iter(cell.values())) for cell in row] for row in rows]
    history=[[b,r.APPROVED[b],i,n,base.dim.DATES[b]]
             for i,(b,n) in enumerate([('B001',176124),('B002',41773),('B003',42248),('B004',3)],1)]
    require(actual in (history[:3],history),'Unexpected audit history')
    return len(rows)==4


def validate(rows):
    got={k['stringValue']:v.get('longValue') for k,v in rows}
    expected,_=metrics()
    bad={k:(got.get(k),v) for k,v in expected.items() if got.get(k)!=v}
    require(not bad and len(rows)==len(expected), 'Mismatch '+str(bad))
    for t in REASONS:
        print('dim_'+t,got[t],'current',got[t+'_current'],'new',got[t+'_new'])
    print('bills',got['bills'],'units',got['units'],'revenue_cents',got['cents'])


def run(action,api,conn):
    require(action in ('probe','apply','verify'),'Unknown action')
    if committed(api,conn):
        print('B004_ALREADY_COMMITTED verification only')
    else:
        require(action!='verify','B004 not committed')
        probe=action=='probe'
        sid=api.batch_execute_statement(**conn,Sqls=plan(probe),StatementName='ws-b004-'+action)['Id']
        base.db.wait(api,sid)
        if probe:
            last=api.describe_statement(Id=sid)['SubStatements'][-1]['Id']
            validate(api.get_statement_result(Id=last)['Records'])
            print('WAREHOUSE_B004_PROBE_OK')
            return
        require(committed(api,conn),'Missing B004 audit')
        print('B004_COMMITTED')
    validate(base.query(api,conn,metrics()[1]))
    print('WAREHOUSE_B004_OK')


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['preview','probe','apply','verify'])
    action=parser.parse_args().action
    if action=='preview':
        print('WAREHOUSE_B004_PLAN_OK',len(plan()),'probe statements,',len(plan(False)),'apply statements')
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
        stage.etl.check_ledger(row)
    conn=base.db.connection(session.client('redshift-serverless'))
    run(action,session.client('redshift-data'),conn)


if __name__=='__main__':
    main()
