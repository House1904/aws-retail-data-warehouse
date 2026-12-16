"""Optional DuckDB rehearsal with the actual workshop CSVs. No AWS calls."""
import duckdb
from probe_warehouse_local import run as initial, con, ROOT, Path, sys
from redshift import warehouse_b002 as w


def execute(probe):
    for q in w.plan(probe):
        if not q.startswith('LOCK TABLE'):
            con.execute(q)


def run(root):
    initial(root)
    for t in ('ws_visit_metrics','ws_dim_guard'):
        con.execute('DROP TABLE '+t)
    for t in w.TARGETS:
        con.execute(f'CREATE TEMP TABLE saved_{t} AS SELECT * FROM dw.{t}')
    for name in w.stage.TABLES:
        con.execute(f"INSERT INTO stg.{name} SELECT *, 'B002' FROM read_csv_auto(?,all_varchar=true)",
                    [str(root/'raw'/'B002'/(name+'.csv'))])
    con.execute('BEGIN')
    execute(True)
    assert dict(con.fetchall())==w.metrics()[0]
    con.execute('ROLLBACK')
    con.execute('BEGIN')
    con.execute("UPDATE stg.customer_visit SET entry_time='23:59',exit_time='00:00' WHERE batch_id='B002'")
    try:
        execute(False)
    except duckdb.ConstraintException as exc:
        assert 'ws_dim_guard' in str(exc)
        con.execute('ROLLBACK')
    else:
        raise AssertionError('Invalid visits accepted')
    assert dict(con.execute(w.base.metrics()[1]).fetchall())==w.base.metrics()[0]
    assert con.execute('SELECT batch_id FROM audit.batch_commit').fetchall()==[('B001',)]
    con.execute('BEGIN')
    execute(False)
    con.execute('COMMIT')
    for t in w.TARGETS:
        assert not con.execute(f'SELECT * FROM saved_{t} EXCEPT SELECT * FROM dw.{t}').fetchall()
    assert dict(con.execute(w.metrics()[1]).fetchall())==w.metrics()[0]
    assert con.execute('SELECT batch_id,manifest_sha256 FROM audit.batch_commit ORDER BY sequence_no').fetchall()==[
        ('B001',w.base.SHA),('B002',w.SHA)]
    print('LOCAL_B002_HISTORY_ROLLBACK_COMMIT_OK')


if __name__=='__main__':
    run(Path(sys.argv[1]) if len(sys.argv)>1 else ROOT/'data/demo')
