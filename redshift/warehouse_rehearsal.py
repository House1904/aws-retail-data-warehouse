"""Rebuild B001-B004 in one temporary Redshift session, with no permanent DML."""
import argparse
import re

from infrastructure import auto_stage, dispatch_preflight
from infrastructure.build_staging import COUNTS, EXPECTED
from . import setup_schema as db, reconcile_b005 as history
from . import warehouse_b001 as first, warehouse_b002, warehouse_b003, warehouse_b004
from .reconcile_b001 import REGION, require

MODULES = dict(B001=first, B002=warehouse_b002, B003=warehouse_b003, B004=warehouse_b004)
PREFIX = '#wh15_'
AUDIT = PREFIX+'audit_batch_commit'


def rewrite(sql, batch):
    sql = re.sub(r'\b(stg|audit|dw)\.', PREFIX+r'\1_', sql)
    # UPDATE dw.dim_x uses dim_x.column in its FROM/WHERE conditions.
    # Match only the current target, leaving source aliases and literals alone.
    target = re.match(r'UPDATE ('+re.escape(PREFIX)+r'dw_(dim_\w+)) SET\b', sql)
    if target:
        temporary, original = target.groups()
        pattern = r"'(?:''|[^'])*'|\b"+re.escape(original)+r'(?=\s*\.)'
        sql = re.sub(pattern, lambda m: temporary if m[0]==original else m[0], sql)
    return re.sub(r'\bws_(\w+)', PREFIX+batch.lower()+r'_\1', sql)


def validate(group):
    require(0 < len(group) <= 40 and sum(len(q.encode()) for q in group)<95000, 'Invalid batch size')
    for q in group:
        identifiers = re.sub(r"'(?:''|[^'])*'", "''", q)
        require(not re.search(r'\b(?:dim|fact)_\w+\s*\.', identifiers, re.I),
                'Unmapped warehouse qualifier in rehearsal')
        require(re.match(r'^(CREATE TEMP TABLE|INSERT INTO|UPDATE) #wh15_[a-z0-9_]+\s',q)
                or q.startswith('SELECT '), 'Non-temporary target')
        require(not re.search(r';|--|/\*|\b(DROP|TRUNCATE|DELETE|ALTER|GRANT|REVOKE|COPY|CALL|EXECUTE|LOCK|COMMIT|ROLLBACK|UNLOAD)\b|\b(dw|audit)\.|DISTSTYLE AUTO',q,re.I),
                'Unexpected rehearsal SQL')
        if 'stg.' in q:
            require(re.fullmatch(r"(CREATE TEMP TABLE|INSERT INTO) #wh15_stg_(\w+)(?: AS)? SELECT \* FROM stg\.\2 WHERE (?:1=0|batch_id='B00[1-4]')",q),
                    'Unexpected staging read')


def setup():
    ddl,_ = db.plan(db.DDL.read_text(encoding='utf-8-sig'))
    queries = []
    for name in ['dw.'+t for t in first.TABLES]+['audit.batch_commit']:
        start = 'CREATE TABLE IF NOT EXISTS '+name+' ('
        sql = next(x for x in ddl if x.startswith(start)).removesuffix(' DISTSTYLE AUTO')
        queries.append(sql.replace(start,'CREATE TEMP TABLE '+PREFIX+name.replace('.','_')+' (',1))
    queries.extend(f'CREATE TEMP TABLE {PREFIX}stg_{t} AS SELECT * FROM stg.{t} WHERE 1=0'
                   for t in sorted(first.SRC))
    return queries


def plan():
    groups = {'setup':setup()}
    for batch, module in MODULES.items():
        lock,*work = module.plan(False)
        require(lock.startswith('LOCK TABLE audit.batch_commit,') and
                work[-1].startswith('INSERT INTO audit.batch_commit') and
                EXPECTED[batch][0] in work[-1], 'Unexpected warehouse plan')
        queries = [f"INSERT INTO {PREFIX}stg_{t} SELECT * FROM stg.{t} WHERE batch_id='{batch}'"
                   for t in sorted(COUNTS[batch])]
        queries.extend(rewrite(q,batch) for q in work)
        groups[batch]=queries
    groups['metrics']=[rewrite(warehouse_b004.metrics()[1],'B004')]
    groups['audit']=[f'SELECT batch_id, manifest_sha256, sequence_no, source_rows FROM {AUDIT} ORDER BY sequence_no']
    for group in groups.values():
        validate(group)
    return groups


def audit(rows):
    expected = [(b, EXPECTED[b][0], i, sum(COUNTS[b].values())) for i,b in enumerate(MODULES,1)]
    actual = [(b['stringValue'],sha['stringValue'],seq['longValue'],n['longValue']) for b,sha,seq,n in rows]
    require(actual==expected, 'Temporary audit mismatch')
    print('TEMP_AUDIT_OK 4 batches 260148 rows')


def rehearse(api,conn,groups):
    session_id=None
    for name,sqls in groups.items():
        args = dict(conn) if session_id is None else dict(SessionId=session_id)
        args.update(StatementName='ws-wh15-'+name,SessionKeepAliveSeconds=90)
        if name in ('metrics','audit'):
            resp=api.execute_statement(**args,Sql=sqls[0])
        else:
            resp=api.batch_execute_statement(**args,Sqls=sqls)
        db.wait(api,resp['Id'])
        if session_id is None:
            session_id=resp.get('SessionId')
        require(session_id and resp.get('SessionId',session_id)==session_id, 'Missing or changed session')
        if name in ('metrics','audit'):
            page=api.get_statement_result(Id=resp['Id'])
            require(not page.get('NextToken'), 'Incomplete results')
            (audit if name=='audit' else warehouse_b004.validate)(page['Records'])
        print('TEMP_STEP_OK',name)


def run(action,session=None):
    require(action in ('preview','probe'),'Unknown operation')
    groups=plan()
    for name,sqls in groups.items():
        print(name,len(sqls),'statements')
    print('WAREHOUSE_REHEARSAL_PLAN_OK')
    if action=='preview':
        return
    auto_stage.run(session,'verify')
    api=session.client('redshift-data')
    conn=db.connection(session.client('redshift-serverless'))
    rehearse(api,conn,groups)
    history.verify_storage(api,conn)
    dispatch_preflight.check(session)
    print('WAREHOUSE_REHEARSAL_OK')


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=('preview','probe'))
    action=parser.parse_args().action
    session=None
    if action=='probe':
        import boto3
        session=boto3.Session(region_name=REGION)
    run(action,session)
