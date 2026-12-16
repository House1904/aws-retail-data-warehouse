"""Optional offline B001 rehearsal using the existing DuckDB compatibility functions."""
from probe_dimensions_local import con, execute, ROOT, Path, sys
from redshift import warehouse_b001 as wh


def batch(probe):
    for stmt in wh.plan(probe):
        if not stmt.startswith('LOCK TABLE'):
            execute([stmt])


def run(root):
    ddl,_ = wh.db.plan(wh.db.DDL.read_text())
    for s in ddl:
        if s.startswith('CREATE TABLE'):
            s = s.replace('IF NOT EXISTS ','').removesuffix(' DISTSTYLE AUTO')
            if 'IDENTITY(' in s:
                key = s.split()[2].replace('.','_')
                con.execute('CREATE SEQUENCE seq_'+key)
                s = s.replace('IDENTITY(1,1)', f"DEFAULT nextval('seq_{key}')")
        execute([s])
    for name in wh.SRC:
        con.execute(f"INSERT INTO stg.{name} SELECT *, 'B001' FROM read_csv_auto(?,all_varchar=true)",
                    [str(root/'raw'/'B001'/(name+'.csv'))])
    con.execute('BEGIN')
    batch(True)
    got = dict(con.fetchall())
    assert got==wh.metrics()[0],got
    con.execute('ROLLBACK')
    assert not con.execute('SELECT * FROM audit.batch_commit').fetchall()
    con.execute('BEGIN')
    con.execute("UPDATE stg.customer_visit SET exit_time='00:00' WHERE visit_id=3")
    import duckdb
    try:
        batch(False)
    except duckdb.ConstraintException as exc:
        assert 'ws_dim_guard' in str(exc),exc
        con.execute('ROLLBACK')
    else:
        raise AssertionError('Invalid visit accepted')
    for name in wh.TABLES:
        assert con.execute('SELECT COUNT(*) FROM dw.'+name).fetchone()==(0,)
    assert not con.execute('SELECT * FROM audit.batch_commit').fetchall()
    con.execute('BEGIN')
    batch(False)
    con.execute('COMMIT')
    assert dict(con.execute(wh.metrics()[1]).fetchall())==wh.metrics()[0]
    assert con.execute('SELECT batch_id,manifest_sha256,source_rows FROM audit.batch_commit').fetchall()==[('B001',wh.SHA,176124)]
    print('LOCAL_B001_ROLLBACK_AND_COMMIT_OK')


if __name__ == '__main__':
    run(Path(sys.argv[1]) if len(sys.argv)>1 else ROOT/'data/demo')
