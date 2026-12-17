"""Optional DuckDB test of history, B004 values and rollback without AWS."""
import duckdb
from probe_warehouse_b003_local import run as history, con, ROOT, Path, sys
from redshift import stage_b004 as stage


def run(root):
    history(root)
    con.execute(stage.statements({t:('unused',b'') for t in stage.TABLES})[1])
    for bad in (True,False):
        con.execute('BEGIN')
        con.execute(stage.guard(False))
        for t in stage.TABLES:
            con.execute(f"INSERT INTO stg.{t} SELECT *, 'B004' FROM read_csv_auto(?,all_varchar=true)",
                        [str(root/'raw'/'B004'/(t+'.csv'))])
        if bad:
            con.execute("UPDATE stg.product SET price=19.44 WHERE batch_id='B004'")
            try:
                con.execute(stage.guard(True))
            except duckdb.ConstraintException:
                con.execute('ROLLBACK')
                continue
            raise AssertionError('Wrong product price accepted')
        con.execute(stage.guard(True))
        con.execute('COMMIT')
    expected,query=stage.metrics(True)
    assert dict(con.execute(query).fetchall())==expected
    print('LOCAL_B004_STAGE_ROLLBACK_OK')


if __name__=='__main__':
    run(Path(sys.argv[1]) if len(sys.argv)>1 else ROOT/'data/demo')
