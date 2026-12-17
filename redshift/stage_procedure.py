"""Generate a restricted owner and fixed staging procedure for the four accepted batches."""
import re
from infrastructure.build_staging import COUNTS, EXPECTED
from redshift.reconcile_b001 import ACCOUNT, require
from redshift.warehouse_b001 import dim

OWNER = 'ws_stage_owner_v1'
SIGNATURE = 'ws_etl.sp_stage_v1(varchar,varchar,varchar,varchar,varchar)'
TABLES = sorted(COUNTS['B001'])


LOCK_TABLE = 'ws_etl.stage_mutex_v1'
OLD_LOCK = 'LOCK TABLE '+', '.join('stg.'+t for t in TABLES)+';'
NEW_LOCK = 'LOCK TABLE '+LOCK_TABLE+';'


def mutex_ddl():
    return [f'CREATE TABLE {LOCK_TABLE} (guard_id INTEGER) DISTSTYLE EVEN',
            f'ALTER TABLE {LOCK_TABLE} OWNER TO {OWNER}']


def body(arn):
    require(re.fullmatch(f'arn:aws:iam::{ACCOUNT}:role/ws-retail-redshift-CopyRole-[a-zA-Z0-9]+',arn),'Unexpected role')
    lines = ['DECLARE', '    seq_no INTEGER;', '    commits INTEGER;', '    n BIGINT; before_rows BIGINT;',
             '    present_rows BIGINT;', '    mismatches INTEGER;', 'BEGIN',
             """    IF p_batch IS NULL OR p_run IS NULL OR p_sha IS NULL OR p_hashes IS NULL
       OR p_intent IS NULL OR p_intent NOT IN ('stage','verify')
       OR LENGTH(p_run) <> 36 OR p_run !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
       OR p_hashes !~ '^[0-9a-f]+$' THEN
        RAISE EXCEPTION 'Invalid stage request';
    END IF;"""]
    for i,(b,(sha,counts)) in enumerate(EXPECTED.items(),1):
        lines.append(f"    {'IF' if i==1 else 'ELSIF'} p_batch='{b}' AND p_sha='{sha}' AND LENGTH(p_hashes)={64*len(counts)} THEN seq_no := {i};")
    lines += ["    ELSE RAISE EXCEPTION 'Unknown batch or manifest'; END IF;",
              '    '+NEW_LOCK,
              '    SELECT COUNT(*) INTO commits FROM audit.batch_commit;',
              "    IF commits > 4 OR seq_no > commits+1 THEN RAISE EXCEPTION 'Invalid order'; END IF;"]
    for i,(b,(sha,counts)) in enumerate(EXPECTED.items(),1):
        lines.append(f"""    SELECT COUNT(*) INTO n FROM audit.batch_commit WHERE batch_id='{b}'
        AND sequence_no={i} AND manifest_sha256='{sha}' AND source_rows={sum(counts.values())}
        AND effective_date=DATE '{dim.DATES[b]}';
    IF commits >= {i} AND n <> 1 THEN RAISE EXCEPTION 'Invalid audit {b}'; END IF;""")
    lines += ["    IF p_intent='verify' AND seq_no>commits THEN RAISE EXCEPTION 'Replay needs commit'; END IF;",
              '    present_rows := 0;', '    mismatches := 0;']
    for t in TABLES:
        cases = ' '.join(f"WHEN '{b}' THEN {counts.get(t,0)}" for b, counts in COUNTS.items())
        lines += [f"    SELECT COUNT(*) INTO n FROM stg.{t} WHERE batch_id=p_batch;",
                  "    present_rows := present_rows + n;",
                  f"    IF n <> (CASE p_batch {cases} ELSE -1 END) THEN mismatches := mismatches + 1; END IF;"]
    lines.append("""    IF seq_no > commits THEN
        SELECT COUNT(*) INTO n FROM ws_etl.stage_receipt_v1 WHERE batch_id=p_batch;
        IF present_rows = 0 AND n <> 0 THEN RAISE EXCEPTION 'Receipt without data'; END IF;
        IF present_rows > 0 THEN
            IF n <> 1 THEN RAISE EXCEPTION 'Missing or duplicate receipt'; END IF;
            SELECT COUNT(*) INTO n FROM ws_etl.stage_receipt_v1
            WHERE batch_id=p_batch AND manifest_sha256=p_sha AND source_rows=present_rows;
            IF n <> 1 THEN RAISE EXCEPTION 'Receipt mismatch'; END IF;
        END IF;
    END IF;
    IF present_rows > 0 OR seq_no <= commits THEN
        IF mismatches <> 0 THEN RAISE EXCEPTION 'Partial staging or invalid replay'; END IF;
        RETURN;
    END IF;""")
    for batch, counts in COUNTS.items():
        lines.append(f"    IF p_batch='{batch}' THEN")
        for i,t in enumerate(sorted(counts)):
            url = f's3://ws-retail-validated-{ACCOUNT}/tables/_copy/{batch}/'
            lines.append(f"""        SELECT COUNT(*) INTO before_rows FROM stg.{t};
        EXECUTE 'COPY stg.{t} FROM ' || quote_literal('{url}' || p_run || '/{t}-' || substring(p_hashes,{1+64*i},64) || '.json') || ' IAM_ROLE ''{arn}'' FORMAT AS PARQUET MANIFEST';
        SELECT COUNT(*) - before_rows INTO n FROM stg.{t};
        IF n <> {counts[t]} THEN RAISE EXCEPTION 'COPY count {t}'; END IF;
        SELECT COUNT(*) INTO n FROM stg.{t} WHERE batch_id='{batch}';
        IF n <> {counts[t]} THEN RAISE EXCEPTION 'Invalid batch rows {t}'; END IF;""")
        lines.append('    END IF;')
    lines.append("""    INSERT INTO ws_etl.stage_receipt_v1(batch_id,manifest_sha256,run_id,source_rows)
    VALUES(p_batch,p_sha,p_run,CASE p_batch """+
                 ' '.join(f"WHEN '{b}' THEN {sum(counts.values())}" for b,counts in COUNTS.items())+' END);')
    return '\n'.join(lines+['END;'])


def copy_check(arn):
    require(re.fullmatch(f'arn:aws:iam::{ACCOUNT}:role/ws-retail-redshift-CopyRole-[a-zA-Z0-9]+',arn),'Unexpected role')
    return f"has_assumerole_privilege('{OWNER}', '{arn}', 'COPY')"


def install(user, arn, *, existing_copy=False):
    require(re.fullmatch('IAMR:ws-retail-workflow-WorkflowRole-[a-zA-Z0-9]+',user), 'Unexpected caller')
    require(re.fullmatch(f'arn:aws:iam::{ACCOUNT}:role/ws-retail-redshift-CopyRole-[a-zA-Z0-9]+',arn),'Unexpected role')
    tables = ', '.join('stg.'+t for t in TABLES)
    # Abort the same transaction on false or NULL before creating the procedure.
    guard = f"SELECT 1 / (CASE WHEN {copy_check(arn)} THEN 1 ELSE 0 END) AS copy_access_required"
    grants = [] if existing_copy else [f"GRANT ASSUMEROLE ON '{arn}' TO {OWNER} FOR COPY"]
    return [f'CREATE USER {OWNER} PASSWORD DISABLE NOCREATEDB NOCREATEUSER',
            *[f'GRANT USAGE ON SCHEMA {schema} TO {OWNER}' for schema in ('stg','audit','ws_etl')],
            'CREATE TABLE ws_etl.stage_receipt_v1 (batch_id varchar(4) NOT NULL, manifest_sha256 varchar(64) NOT NULL, run_id varchar(36) NOT NULL, source_rows bigint NOT NULL) DISTSTYLE EVEN',
            f'GRANT SELECT, INSERT ON TABLE ws_etl.stage_receipt_v1 TO {OWNER}',
            f'GRANT SELECT ON TABLE audit.batch_commit TO {OWNER}',
            f'GRANT SELECT, INSERT ON TABLE {tables} TO {OWNER}',
            *grants, guard, *mutex_ddl(),
            f"""CREATE PROCEDURE ws_etl.sp_stage_v1(p_batch varchar, p_run varchar, p_sha varchar, p_hashes varchar, p_intent varchar)
AS $$
{body(arn)}
$$ LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog""",
            f'REVOKE EXECUTE ON PROCEDURE {SIGNATURE} FROM PUBLIC',
            f'ALTER PROCEDURE {SIGNATURE} OWNER TO {OWNER}',
            f'GRANT EXECUTE ON PROCEDURE {SIGNATURE} TO "{user}"']


def repair(user, arn):
    ddl = install(user, arn, existing_copy=True)
    return mutex_ddl() + [ddl[-4].replace('CREATE PROCEDURE', 'CREATE OR REPLACE PROCEDURE', 1),
                          ddl[-3], ddl[-1]]
