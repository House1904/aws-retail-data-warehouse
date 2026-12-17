"""Exercise the SCD2 SQL against all demo batches through B004, offline."""
from probe_stage_b004_local import run as stage, con, Path, ROOT, sys, duckdb
from redshift import warehouse_b004 as w


def execute(probe):
    for sql in w.plan(probe):
        if not sql.startswith('LOCK TABLE'):
            con.execute(sql)


def run(root):
    stage(root)
    for t in ('ws_b004_guard','ws_dim_guard'):
        con.execute('DROP TABLE '+t)
    for t in w.base.FACTS:
        con.execute(f'CREATE TEMP TABLE saved4_{t} AS SELECT * FROM dw.fact_{t}')
    con.execute('BEGIN')
    execute(True)
    assert dict(con.fetchall())==w.metrics()[0]
    assert dict(con.execute(w.prior.metrics()[1]).fetchall())==w.prior.metrics()[0]
    con.execute('ROLLBACK')
    con.execute('BEGIN')
    con.execute("UPDATE dw.fact_sales SET employee_key=-999 WHERE sales_id=(SELECT MIN(sales_id) FROM dw.fact_sales)")
    try:
        execute(False)
    except duckdb.ConstraintException as exc:
        assert 'ws_dim_guard' in str(exc)
        con.execute('ROLLBACK')
    else:
        raise AssertionError('Broken employee link accepted')
    assert con.execute('SELECT COUNT(*) FROM audit.batch_commit').fetchone()==(3,)
    assert dict(con.execute(w.prior.metrics()[1]).fetchall())==w.prior.metrics()[0]
    con.execute('BEGIN')
    execute(False)
    con.execute('COMMIT')
    got=dict(con.execute(w.metrics()[1]).fetchall())
    assert got==w.metrics()[0],got
    for t in w.base.FACTS:
        for a,b in [('saved4_', 'dw.fact_'),('dw.fact_','saved4_')]:
            assert not con.execute(f'SELECT * FROM {a}{t} EXCEPT ALL SELECT * FROM {b}{t}').fetchall()
    assert con.execute("SELECT manifest_sha256 FROM audit.batch_commit WHERE batch_id='B004'").fetchall()==[(w.SHA,)]
    print('LOCAL_B004_SCD2_HISTORY_ROLLBACK_OK')


if __name__=='__main__':
    run(Path(sys.argv[1]) if len(sys.argv)>1 else ROOT/'data/demo')
