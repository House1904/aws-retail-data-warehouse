"""Optional DuckDB rehearsal. Run with demo root and installed duckdb + pyarrow."""
from probe_dimensions_local import con, ROOT, Path, sys
from redshift import stage_b002 as s
from infrastructure.build_etl import bundle
from tempfile import TemporaryDirectory
import duckdb


def run(root):
    ns={'__name__':'local_etl'}
    exec(bundle(),ns)
    for stmt in s.wh.db.plan(s.wh.db.DDL.read_text())[0]:
        if stmt.startswith('CREATE SCHEMA') or ' stg.' in stmt or ' audit.' in stmt:
            con.execute(stmt.removesuffix(' DISTSTYLE AUTO'))
    for name in s.wh.SRC:
        con.execute(f"INSERT INTO stg.{name} SELECT *, 'B001' FROM read_csv_auto(?,all_varchar=true)",
                    [str(root/'raw'/'B001'/(name+'.csv'))])
    con.execute("INSERT INTO audit.batch_commit VALUES ('B001',?,1,'2019-01-01',176124,current_timestamp)",
                [s.wh.SHA])
    with TemporaryDirectory() as folder:
        def put(zone,key,blob):
            assert zone=='validated'
            (Path(folder)/key.split('/')[1]).write_bytes(blob)
        report=ns['process']('B002','v','12345678-1234-1234-1234-123456789012',
                             lambda k,v:(root/'raw'/k).read_bytes(),put)
        sql=s.statements(s.manifests(report))
        for mode in ('partial','full','duplicate'):
            con.execute('BEGIN')
            try:
                for stmt in sql[1:]:
                    if stmt.startswith('COPY'):
                        name=stmt.split()[1].split('.')[1]
                        if mode=='partial' and name=='event':
                            continue
                        con.execute(f'INSERT INTO stg.{name} SELECT * FROM read_parquet(?)',
                                    [str(Path(folder)/name)])
                    else:
                        con.execute(stmt)
                assert mode=='full'
                con.execute('COMMIT')
                con.execute('DROP TABLE ws_b002_guard')  # emulate end of Data API session
            except duckdb.ConstraintException as exc:
                assert mode!='full' and 'ws_b002_guard' in str(exc)
                con.execute('ROLLBACK')
            loaded=mode!='partial'
            values,query=s.metrics(loaded)
            assert dict(con.execute(query).fetchall())==values
    print('LOCAL_B002_PARTIAL_ROLLBACK_LOAD_REPLAY_OK')


if __name__=='__main__':
    run(Path(sys.argv[1]) if len(sys.argv)>1 else ROOT/'data/demo')
