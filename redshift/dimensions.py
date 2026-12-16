"""WS 06.5. Generate reusable SQL. The CLI runs only against temporary dimensions."""
import argparse
import re

if __package__:
    from . import setup_schema as db
else:
    import setup_schema as db

COUNTS = dict(date=2557, time=1440, store=60, schedule=80, payment_method=5,
              weather=19, event=2880, customer=6000, product=100, employee=784)
DATES = dict(B001='2019-01-01', B002='2023-01-01', B003='2024-01-01', B004='2025-01-01')
TYPE1 = dict(store='location', schedule='work_day_1 work_day_2 work_day_3 work_day_4 work_day_5 entry_hour exit_hour',
             payment_method='method_name', event='store_id event_name start_date finish_date event_duration_days')
TYPE2 = dict(customer='full_name age gender location customer_membership',
             product='product_name price main_ingredient', employee='employee_name age gender schedule_key store_key')
DIGITS = ' UNION ALL '.join(f'SELECT {i} AS n' for i in range(10))
NUMBERS = f"""SELECT a.n+10*b.n+100*c.n+1000*d.n AS idx
 FROM ({DIGITS}) a CROSS JOIN ({DIGITS}) b CROSS JOIN ({DIGITS}) c CROSS JOIN ({DIGITS}) d"""


def calendars(prefix):
    return [f"""INSERT INTO {prefix}date
SELECT CAST(TO_CHAR(dt,'YYYYMMDD') AS INTEGER), dt, EXTRACT(year FROM dt),
 EXTRACT(quarter FROM dt), 'Q'||TO_CHAR(dt,'Q'), EXTRACT(month FROM dt),
 TRIM(TO_CHAR(dt,'Month')), TO_CHAR(dt,'YYYY-MM'), CAST(TO_CHAR(dt,'IW') AS INTEGER),
 CAST(TO_CHAR(dt,'IYYY') AS INTEGER), EXTRACT(day FROM dt),
 CASE WHEN EXTRACT(dow FROM dt)=0 THEN 7 ELSE EXTRACT(dow FROM dt) END,
 TRIM(TO_CHAR(dt,'Day')), EXTRACT(dow FROM dt) IN (0,6), 'B001', GETDATE()
FROM (SELECT DATE '2019-01-01'+idx AS dt FROM ({NUMBERS}) nums WHERE idx<2557) days_src
LEFT JOIN {prefix}date AS existing_date ON existing_date.full_date=days_src.dt WHERE existing_date.date_key IS NULL""",
        f"""INSERT INTO {prefix}time
SELECT hh*100+mm, CAST(LPAD(CAST(hh AS VARCHAR(2)),2,'0')||':'||
 LPAD(CAST(mm AS VARCHAR(2)),2,'0')||':00' AS TIME), hh, mm,
 CASE WHEN hh BETWEEN 5 AND 11 THEN 'Morning' WHEN hh BETWEEN 12 AND 16 THEN 'Afternoon'
 WHEN hh BETWEEN 17 AND 20 THEN 'Evening' ELSE 'Night' END,
 hh IN (11,12,17,18), 'B001', GETDATE()
FROM (SELECT CAST(FLOOR(idx/60.0) AS INTEGER) AS hh, MOD(idx,60) AS mm
 FROM ({NUMBERS}) nums WHERE idx<1440) minutes_src
LEFT JOIN {prefix}time AS existing_time ON existing_time.time_key=hh*100+mm WHERE existing_time.time_key IS NULL"""]


def source(name, batch, prefix):
    cols = 'x.*'
    joins = ''
    if name == 'schedule':
        cols = ('x.schedule_id, x.work_day_1,x.work_day_2,x.work_day_3,x.work_day_4,x.work_day_5,'
                ' CAST(x.entry_hour AS TIME) AS entry_hour, CAST(x.exit_hour AS TIME) AS exit_hour')
    elif name == 'event':
        cols += ', x.finish_date-x.start_date+1 AS event_duration_days'
    elif name == 'employee':
        cols += ', sh.schedule_key, st.store_key'
        joins = (f' LEFT JOIN {prefix}schedule sh ON sh.schedule_id=x.schedule_id'
                 f' LEFT JOIN {prefix}store st ON st.store_id=x.store_id')
    return f"(SELECT {cols} FROM stg.{name} x{joins} WHERE x.batch_id='{batch}') s"


def changes(cols, alias):
    return ' OR '.join(f'{alias}.{c}<>s.{c}' for c in cols)


def dimensions(batch, prefix='dw.dim_'):
    """Caller supplies the encompassing fact/audit transaction and ws_dim_guard."""
    date = "DATE '"+DATES[batch]+"'"
    sql = calendars(prefix) if batch == 'B001' else []
    if batch != 'B004':
        sql.append(f"INSERT INTO ws_dim_guard SELECT CASE WHEN COUNT(*)=0 THEN 1 ELSE NULL END "
                   f"FROM stg.event WHERE batch_id='{batch}' AND finish_date<start_date")
    if batch != 'B004':
        sql.append(f"""INSERT INTO {prefix}weather (weather_condition,last_batch_id,updated_at)
SELECT w.condition_text, '{batch}', GETDATE()
FROM (SELECT DISTINCT TRIM(weather_condition) AS condition_text
      FROM stg.weather_store WHERE batch_id='{batch}') w
LEFT JOIN {prefix}weather d ON d.weather_condition=w.condition_text WHERE d.weather_key IS NULL""")
    for name, attrs in {**TYPE1, **TYPE2}.items():
        if (batch in ('B002','B003') and name != 'event') or (batch == 'B004' and name in TYPE1):
            continue
        key, dest = name+'_id', prefix+name
        cols = attrs.split()
        src = source(name, batch, prefix)
        names = ', '.join([key]+cols)
        values = ', '.join('s.'+c for c in [key]+cols)
        target = dest.split('.')[-1]
        meta = f"'{batch}', GETDATE()"
        if name in TYPE1:
            sets = ', '.join(f'{c}=s.{c}' for c in cols)
            sql += [f"""UPDATE {dest} SET {sets}, last_batch_id='{batch}', updated_at=GETDATE()
FROM {src} WHERE {target}.{key}=s.{key} AND ({changes(cols,target)})""",
                    f"""INSERT INTO {dest} ({names},last_batch_id,updated_at)
SELECT {values}, {meta} FROM {src} LEFT JOIN {dest} d ON d.{key}=s.{key}
WHERE d.{key} IS NULL"""]
            continue
        # Non-null guard rejects same-day or backdated changes, and missing employee lookups.
        bad = f"d.valid_from>{date} OR (d.valid_from={date} AND ({changes(cols,'d')}))"
        if name == 'employee':
            bad += ' OR s.schedule_key IS NULL OR s.store_key IS NULL'
        reason = " || ".join(f"CASE WHEN p.{c}<>s.{c} THEN '{c},' ELSE '' END" for c in cols)
        sql += [f"""INSERT INTO ws_dim_guard
SELECT CASE WHEN COUNT(*)=0 THEN 1 ELSE NULL END FROM {src}
LEFT JOIN {dest} d ON d.{key}=s.{key} AND d.is_current WHERE {bad}""",
                f"""UPDATE {dest} SET valid_to={date}, is_current=FALSE,
last_batch_id='{batch}',updated_at=GETDATE()
FROM {src} WHERE {target}.{key}=s.{key} AND {target}.is_current AND ({changes(cols,target)})""",
                f"""INSERT INTO {dest} ({names},valid_from,valid_to,is_current,change_reason,
version_batch_id,last_batch_id,updated_at)
SELECT {values}, {date}, DATE '9999-12-31', TRUE,
 CASE WHEN p.{key} IS NULL THEN 'Initial' ELSE RTRIM({reason},',') END, '{batch}', {meta}
FROM {src} LEFT JOIN {dest} d ON d.{key}=s.{key} AND d.is_current
LEFT JOIN {dest} p ON p.{key}=s.{key} AND p.valid_to={date} AND NOT p.is_current
WHERE d.{key} IS NULL"""]
    return sql


def summary(prefix):
    rows = []
    for name in COUNTS:
        key = dict(date='date_key', time='time_key', weather='weather_condition').get(name, name+'_id')
        rows.append(f"SELECT '{name}' AS dim_name, COUNT(*) AS n, COUNT(DISTINCT {key}) AS keys_n FROM {prefix}{name}")
    return ' UNION ALL '.join(rows)


def rehearsal():
    prefix = 'ws_probe_'
    ddl, _ = db.plan(db.DDL.read_text(encoding='utf-8-sig'))
    sql = ['CREATE TEMP TABLE ws_dim_guard (ok INTEGER NOT NULL)']
    for name in COUNTS:
        start = 'CREATE TABLE IF NOT EXISTS dw.dim_'+name+' ('
        table = next(x for x in ddl if x.startswith(start))
        # Redshift rejects explicit AUTO options on temporary tables.
        table = table.removesuffix(' DISTSTYLE AUTO')
        if re.search(r'\b(?:DISTSTYLE|SORTKEY|ENCODE)\s+AUTO\b', table, re.I):
            raise ValueError('Unsupported AUTO option on temporary dimension '+name)
        sql.append(table.replace(start,'CREATE TEMP TABLE '+prefix+name+' (',1))
    sql.extend(dimensions('B001', prefix))
    sql.append(summary(prefix))
    if len(sql)>40 or any(re.search(r'\b(?:dw|audit)\.', s) for s in sql):
        raise ValueError('Unsafe probe')
    return sql


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview','probe'])
    action = parser.parse_args().action
    sql = rehearsal()
    print(len(sql), 'statements, 10 temporary dimensions')
    if action == 'preview':
        print('DIMENSION_PLAN_OK')
        return
    import boto3
    session = boto3.Session(region_name='ap-southeast-1')
    conn = db.connection(session.client('redshift-serverless'))
    api = session.client('redshift-data')
    sid = api.batch_execute_statement(**conn, Sqls=sql, StatementName='ws-dimension-probe')['Id']
    db.wait(api, sid)
    last = api.describe_statement(Id=sid)['SubStatements'][-1]['Id']
    rows = api.get_statement_result(Id=last)['Records']
    observed = {}
    for name, total, unique in rows:
        observed[name['stringValue']] = (total['longValue'], unique['longValue'])
    for name,n in COUNTS.items():
        print(name, observed.get(name), 'expected', n)
    if observed != {k:(v,v) for k,v in COUNTS.items()}:
        raise RuntimeError('Dimension count or unique key mismatch')
    print('DIMENSION_PROBE_OK')


if __name__ == '__main__':
    main()
