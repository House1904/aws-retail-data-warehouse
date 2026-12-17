"""Phase 10.13. A single fixed B004 COPY through the actual workflow role."""
import argparse
import hashlib
import json
import re

from infrastructure import workflow_call as call, build_workflow as build
from redshift import copy_identity as ci
from redshift.reconcile_b001 import REGION, require

NAME = build.COPY_NAME
RUN = build.COPY_RUN
EXECUTION = call.w.ARN.replace(':stateMachine:', ':execution:') + ':' + NAME
PAYLOAD = json.dumps({'copy_probe': RUN}, separators=(',', ':'))


def check_sql(report, user):
    sql = ci.statements(report, user)[1:]  # IAM authentication replaces SET LOCAL.
    def digest(match):
        value = hashlib.sha256(match[2].encode()).hexdigest()
        return f"SHA2({match[1]},256)='{value}'"
    sql = [re.sub(r"(full_name|employee_name)='([^']+)'", digest, s) for s in sql]
    task = json.loads(build.definition())['States']['SubmitCopyProbe']
    require(task['Parameters'] == {
        'WorkgroupName': ci.base.db.WG, 'Database': ci.base.db.DB,
        'StatementName': 'ws-b004-temp-copy-v1', 'ClientToken.$': '$.token', 'Sqls': sql
    } and len(sql) == 11, 'Review fixed SQL and B004 manifests')


def storage(session, conn):
    ci.base.history.verify_storage(session.client('redshift-data'), conn)


def status(sf):
    result = sf.describe_execution(executionArn=EXECUTION)
    print('WORKFLOW_COPY_EXECUTION', result['status'])
    if result['status'] == 'RUNNING':
        return False
    require(result['status'] == 'SUCCEEDED', str((result.get('error'), result.get('cause'))))
    require(json.loads(result['input']) == json.loads(PAYLOAD), 'Unexpected execution input')
    data = json.loads(result['output'])
    require(data.get('state') == 'TEMP_COPY_MATCH' and data.get('status') == 'FINISHED'
            and data.get('database') == 'retail' and data.get('run') == RUN
            and data.get('statement_id'), 'Unexpected COPY result')
    print(json.dumps(data, indent=2))
    print('WORKFLOW_COPY_OK')
    return True


def run(session, action):
    require(action in ('preview', 'start', 'status', 'verify'), 'Invalid action')
    sf = session.client('stepfunctions')
    if action in ('status', 'verify'):
        complete = status(sf)
        if action == 'status':
            return
        require(complete, 'Wait for completion')
    deployed = call.prepare(session, sf, copy_probe=True)
    require(deployed or action == 'preview', 'Review and deploy workflow first')
    user = ci.access.p.targets(sf)[ci.access.p.MAIN]
    role = ci.copy_role(session)
    conn = ci.base.db.connection(session.client('redshift-serverless'))
    require(ci.privileges(session.client('redshift-data'), conn, user, role), 'COPY access missing')
    if action != 'preview':
        storage(session, conn)
    check_sql(ci.base.sources(session, RUN), user)
    print('WORKFLOW_COPY_PREVIEW_OK', 'DEPLOYED' if deployed else 'UPDATE_REQUIRED')
    if action == 'preview':
        return
    ci.base.dispatch_preflight.check(session)
    if action == 'verify':
        print('WORKFLOW_COPY_VERIFY_OK')
        return
    result = sf.start_execution(stateMachineArn=call.w.ARN, name=NAME, input=PAYLOAD)
    print('WORKFLOW_COPY_STARTED', result['executionArn'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview', 'start', 'status', 'verify'])
    args = parser.parse_args()
    import boto3
    run(boto3.Session(region_name=REGION), args.action)
