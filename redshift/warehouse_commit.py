"""Fixed B001-B004 warehouse procedures. Only the dispatcher procedure is exposed."""
import re
from .warehouse_rehearsal import MODULES, first, COUNTS, EXPECTED
from .reconcile_b001 import require

OWNER = 'ws_commit_owner_v1'
MUTEX = 'ws_etl.commit_mutex_v1'
ENTRY = 'sp_commit_v1'
SIGNATURE = 'ws_etl.'+ENTRY+'(varchar,varchar,varchar,varchar)'
NAMES = {b: 'sp_load_'+b.lower()+'_v1' for b in MODULES}


def helper(batch):
    lock,*work = MODULES[batch].plan(False)
    require(lock.startswith('LOCK TABLE audit.batch_commit,') and
            work[-1].startswith('INSERT INTO audit.batch_commit') and
            EXPECTED[batch][0] in work[-1], 'Unexpected warehouse plan')
    temps = []
    for q in work:
        require(not re.search(r';|--|/\*|\$\$|\b(COMMIT|ROLLBACK|TRUNCATE|DELETE|GRANT|EXECUTE|CALL|DROP|ALTER|COPY|LOCK)\b',q,re.I),
                'Unsafe SQL in load plan')
        match = re.match(r'CREATE TEMP TABLE (ws_\w+) ',q)
        if match:
            temps.append(match[1])
        else:
            target = re.match(r'(?:UPDATE|INSERT INTO) ([\w.]+)\s',q)
            require(target and (target[1] in temps or target[1] in {'dw.'+t for t in first.TABLES}
                    or (q==work[-1] and target[1]=='audit.batch_commit')), 'Unexpected DML')
    require(temps and len(temps)==len(set(temps)), 'Invalid temp objects')
    # Names are local to this call. Never drop an object before creating it.
    sql = ';\n'.join(work+['DROP TABLE '+t for t in reversed(temps)])
    sql = re.sub(r'\bws_(\w+)',r'#wc15_\1',sql)
    return 'BEGIN\n'+sql+';\nEND;'


def entry():
    lines = ["""DECLARE
    v_seq integer;
    v_commits bigint;
    v_count bigint;
    v_rows bigint;
BEGIN
    IF p_batch IS NULL OR p_run IS NULL OR p_sha IS NULL OR p_intent IS NULL
       OR p_intent NOT IN ('verify','commit') OR LENGTH(p_sha) <> 64
       OR LENGTH(p_batch) <> 4 OR LENGTH(p_run) <> 36
       OR p_run !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' THEN
        RAISE EXCEPTION 'Invalid warehouse request';
    END IF;"""]
    for i,b in enumerate(MODULES,1):
        lines.append(f"    {'IF' if i==1 else 'ELSIF'} p_batch='{b}' AND p_sha='{EXPECTED[b][0]}' THEN v_seq := {i}; v_rows := {sum(COUNTS[b].values())};")
    lines.append(f"""    ELSE RAISE EXCEPTION 'Batch or manifest rejected'; END IF;
    LOCK TABLE {MUTEX};
    SELECT COUNT(*) INTO v_commits FROM audit.batch_commit;
    IF v_commits > 4 OR v_seq > v_commits+1 THEN RAISE EXCEPTION 'Invalid commit sequence'; END IF;""")
    for i,b in enumerate(MODULES,1):
        lines.append(f"""    IF v_commits >= {i} THEN
        SELECT COUNT(*) INTO v_count FROM audit.batch_commit
        WHERE sequence_no={i} AND batch_id='{b}' AND manifest_sha256='{EXPECTED[b][0]}'
        AND effective_date=DATE '{first.dim.DATES[b]}' AND source_rows={sum(COUNTS[b].values())};
        IF v_count <> 1 THEN RAISE EXCEPTION 'Audit mismatch {b}'; END IF;
    END IF;""")
    lines.append("""    IF v_seq <= v_commits THEN RETURN; END IF;
    IF p_intent <> 'commit' THEN RAISE EXCEPTION 'Verify requires prior commit'; END IF;
    SELECT COUNT(*) INTO v_count FROM ws_etl.stage_receipt_v1 WHERE batch_id=p_batch;
    IF v_count <> 1 THEN RAISE EXCEPTION 'Missing or duplicate receipt'; END IF;
    SELECT COUNT(*) INTO v_count FROM ws_etl.stage_receipt_v1
    WHERE batch_id=p_batch AND run_id=p_run AND manifest_sha256=p_sha AND source_rows=v_rows;
    IF v_count <> 1 THEN RAISE EXCEPTION 'Wrong staging receipt'; END IF;""")
    for i,(b,name) in enumerate(NAMES.items(),1):
        lines.append(f"    {'IF' if i==1 else 'ELSIF'} v_seq={i} THEN CALL ws_etl.{name}();")
    lines.append("""    ELSE RAISE EXCEPTION 'Invalid load'; END IF;
    SELECT COUNT(*) INTO v_count FROM audit.batch_commit;
    IF v_count <> v_seq THEN RAISE EXCEPTION 'Unexpected audit count'; END IF;
    SELECT COUNT(*) INTO v_count FROM audit.batch_commit
    WHERE batch_id=p_batch AND sequence_no=v_seq AND manifest_sha256=p_sha AND source_rows=v_rows;
    IF v_count <> 1 THEN RAISE EXCEPTION 'Missing commit'; END IF;
END;""")
    return '\n'.join(lines)


def bodies():
    return {NAMES[b]:helper(b) for b in MODULES} | {ENTRY:entry()}


def groups(user):
    require(re.fullmatch(r'IAMR:ws-retail-workflow-WorkflowRole-[A-Za-z0-9]+',user),'Invalid caller')
    setup = [f'CREATE USER {OWNER} PASSWORD DISABLE NOCREATEDB NOCREATEUSER',
             f'GRANT TEMPORARY ON DATABASE retail TO {OWNER}',
             *[f'GRANT USAGE ON SCHEMA {s} TO {OWNER}' for s in ('ws_etl','audit','stg','dw')],
             f'CREATE TABLE {MUTEX} (guard_id INTEGER) DISTSTYLE EVEN',
             f'ALTER TABLE {MUTEX} OWNER TO {OWNER}',
             'GRANT SELECT ON TABLE ws_etl.stage_receipt_v1, '+', '.join('stg.'+t for t in sorted(first.SRC))+' TO '+OWNER,
             'GRANT SELECT, INSERT ON TABLE audit.batch_commit, '+', '.join('dw.'+t for t in sorted(first.TABLES))+' TO '+OWNER,
             'GRANT UPDATE ON TABLE dw.dim_customer, dw.dim_employee, dw.dim_product TO '+OWNER]
    result = [setup, []]
    for i,(name,body) in enumerate(bodies().items()):
        public_entry = name==ENTRY
        sig = SIGNATURE if public_entry else 'ws_etl.'+name+'()'
        args = '(p_batch varchar, p_run varchar, p_sha varchar, p_intent varchar)' if public_entry else '()'
        mode = 'DEFINER' if public_entry else 'INVOKER'
        ddl = f'CREATE PROCEDURE ws_etl.{name}{args} AS $$\n{body}\n$$ LANGUAGE plpgsql SECURITY {mode} SET search_path = pg_catalog'
        result[int(i>=2)].extend([ddl, f'REVOKE EXECUTE ON PROCEDURE {sig} FROM PUBLIC',
                                  f'ALTER PROCEDURE {sig} OWNER TO {OWNER}'])
    result[1].append(f'GRANT EXECUTE ON PROCEDURE {SIGNATURE} TO "{user}"')
    for group in result:
        require(len(group)<=40 and sum(len(q.encode()) for q in group)<95000,'Check batch size')
    return result
