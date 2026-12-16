"""Optional DuckDB integration test on the demo CSVs, no AWS operations."""
import sys
import re
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from redshift import dimensions as dim

con = duckdb.connect()
con.execute("CREATE MACRO GETDATE() AS current_timestamp")
con.execute("""CREATE MACRO TO_CHAR(dt,fmt) AS CASE fmt
 WHEN 'Q' THEN CAST(quarter(dt) AS VARCHAR)
 WHEN 'Month' THEN monthname(dt) WHEN 'Day' THEN dayname(dt)
 WHEN 'YYYY-MM' THEN strftime(dt,'%Y-%m') WHEN 'IW' THEN strftime(dt,'%V')
 WHEN 'IYYY' THEN strftime(dt,'%G') WHEN 'YYYYMMDD' THEN strftime(dt,'%Y%m%d') END""")


def execute(sql):
    for stmt in sql:
        if 'IDENTITY(' in stmt:
            seq = 'seq_'+stmt.split()[3]
            con.execute('CREATE SEQUENCE '+seq)
            stmt = stmt.replace('IDENTITY(1,1)', f"DEFAULT nextval('{seq}')")
        if stmt.startswith('CREATE TABLE IF NOT EXISTS stg.'):
            stmt = stmt.removesuffix(' DISTSTYLE AUTO')
        con.execute(stmt)


def probe(root):
    ddl,_ = dim.db.plan(dim.db.DDL.read_text())
    execute([ddl[0]]+[s for s in ddl if 'EXISTS stg.' in s])
    for batch in dim.DATES:
        for f in (root/'raw'/batch).glob('*.csv'):
            if f.stem in (*dim.TYPE1,*dim.TYPE2,'weather_store'):
                con.execute(f"INSERT INTO stg.{f.stem} SELECT *, '{batch}' FROM read_csv_auto(?,all_varchar=true)",[str(f)])
    p = 'ws_probe_'
    execute(dim.rehearsal())
    assert {k:(n,u) for k,n,u in con.fetchall()} == {k:(v,v) for k,v in dim.COUNTS.items()}
    assert con.execute("SELECT iso_year,iso_week,iso_weekday FROM ws_probe_date WHERE date_key=20210101").fetchone()==(2020,53,5)
    assert con.execute('SELECT count(*) FROM ws_probe_time WHERE is_peak_time').fetchone()==(240,)
    execute(dim.dimensions('B001',p))
    for batch in ['B002','B003','B004','B004']:
        execute(dim.dimensions(batch,p))
    assert con.execute('SELECT count(*) FROM ws_probe_event').fetchone()==(4320,)
    for name, reason in [('customer','customer_membership'),('employee','schedule_key'),('product','price')]:
        assert con.execute(f'SELECT count(*),sum(CASE WHEN is_current THEN 1 ELSE 0 END) FROM {p}{name}').fetchone()==(dim.COUNTS[name]+1,dim.COUNTS[name])
        rows = con.execute(f"SELECT valid_from,valid_to,change_reason FROM {p}{name} WHERE {name}_id=1 ORDER BY valid_from").fetchall()
        assert len(rows)==2 and str(rows[0][1])=='2025-01-01' and rows[0][1]==rows[1][0] and rows[1][2]==reason, rows
    con.execute("UPDATE stg.store SET location='Revised' WHERE store_id=1")
    execute([s for s in dim.dimensions('B001',p) if s.startswith(('UPDATE ws_probe_store ', 'INSERT INTO ws_probe_store '))])
    assert con.execute("SELECT count(*),max(location) FROM ws_probe_store WHERE store_id=1").fetchone()==(1,'Revised')
    print('LOCAL_DIMENSIONS_OK')


if __name__ == '__main__':
    probe(Path(sys.argv[1]) if len(sys.argv)>1 else ROOT/'data/demo')
