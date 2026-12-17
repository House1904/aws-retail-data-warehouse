"""Optional DuckDB rehearsal with the actual workshop CSVs. No AWS calls."""
import duckdb
from probe_warehouse_b002_local import run as initial, con, ROOT, Path, sys
from redshift import warehouse_b003 as w


def execute(probe):
    for q in w.plan(probe):
        if not q.startswith('LOCK TABLE'):
            con.execute(q)


def run(root):
    initial(root)
    for t in ('ws_visit_metrics','ws_dim_guard','ws_b002_guard'):
        con.execute('DROP TABLE '+t)
    for t in w.TARGETS:
        con.execute(f'CREATE TEMP TABLE saved3_{t} AS SELECT * FROM dw.{t}')
    for name in w.stage.TABLES:
        con.execute(f"INSERT INTO stg.{name} SELECT *, 'B003' FROM read_csv_auto(?,all_varchar=true)",
                    [str(root/'raw'/'B003'/(name+'.csv'))])
    con.execute('BEGIN')
    execute(True)
    assert dict(con.fetchall())==w.metrics()[0]
    con.execute('ROLLBACK')
    con.execute('BEGIN')
    con.execute("UPDATE stg.customer_visit SET entry_time='23:59',exit_time='00:00' WHERE batch_id='B003'")
    try:
        execute(False)
    except duckdb.ConstraintException as exc:
        assert 'ws_dim_guard' in str(exc)
        con.execute('ROLLBACK')
    else:
        raise AssertionError('Invalid visits accepted')
    assert dict(con.execute(w.prior.metrics()[1]).fetchall())==w.prior.metrics()[0]
    assert con.execute('SELECT batch_id FROM audit.batch_commit ORDER BY sequence_no').fetchall()==[('B001',),('B002',)]
    con.execute('BEGIN')
    execute(False)
    con.execute('COMMIT')
    for t in w.TARGETS:
        assert not con.execute(f'SELECT * FROM saved3_{t} EXCEPT SELECT * FROM dw.{t}').fetchall()
    assert dict(con.execute(w.metrics()[1]).fetchall())==w.metrics()[0]
    assert con.execute('SELECT batch_id,manifest_sha256 FROM audit.batch_commit ORDER BY sequence_no').fetchall()==[
        ('B001',w.base.SHA),('B002',w.prior.SHA),('B003',w.SHA)]
    checks=(ROOT/'redshift/02_checks.sql').read_text()
    queries=[q.strip() for q in checks.split(';') if q.strip()]
    results=[con.execute(q).fetchall() for q in queries]
    assert results[0][0][:3]==(64741,21646,129270) and str(results[0][0][3])=='8028706.30'
    assert results[1]==[(30889,4320,131520)] and results[2]==[(66,)]
    assert results[3]==[(2023,389),(2024,388)] and not any(results[4:])
    print('REFERENCE_CHECKS_OK',len(results))
    print('LOCAL_B003_HISTORY_ROLLBACK_COMMIT_OK')


if __name__=='__main__':
    run(Path(sys.argv[1]) if len(sys.argv)>1 else ROOT/'data/demo')
