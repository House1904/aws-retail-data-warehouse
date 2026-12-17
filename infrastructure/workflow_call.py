"""Run the fixed CALL through the main workflow, once, after stack review."""
import argparse
import copy
import json

from infrastructure import procedure_access as access, workflow_identity as w
from infrastructure import build_workflow as build
from redshift.reconcile_b001 import REGION, require

NAME = build.CALL_NAME
PAYLOAD = '{"procedure_probe":true}'
EXECUTION = w.ARN.replace(':stateMachine:', ':execution:') + ':' + NAME


def status(sf):
    result = sf.describe_execution(executionArn=EXECUTION)
    print('WORKFLOW_CALL_EXECUTION', result['status'])
    if result['status'] == 'RUNNING':
        return
    require(result['status'] == 'SUCCEEDED', str((result.get('error'), result.get('cause'))))
    require(json.loads(result['input']) == json.loads(PAYLOAD), 'Wrong probe input')
    data = json.loads(result['output'])
    require(data.get('state') == 'PROCEDURE_CALLED' and data.get('database') == 'retail'
            and data.get('status') == 'FINISHED'
            and data.get('sql', '').strip().rstrip(';') == 'CALL ws_etl.sp_access_probe()'
            and data.get('statement_id'), 'Unexpected procedure result')
    print(json.dumps(data, indent=2))
    print('WORKFLOW_CALL_OK')


def prepare(session, sf, *, copy_probe=False):
    require(access.run(session, 'preview') is True, 'Complete procedure_access first')
    cf = session.client('cloudformation')
    stack = cf.describe_stacks(StackName=w.perms.MAIN)['Stacks'][0]
    group = session.client('redshift-serverless').get_workgroup(workgroupName='ws-retail-wg')
    arn = group['workgroup']['workgroupArn']
    require(stack['StackStatus'] == 'UPDATE_COMPLETE' and any(
        x['ParameterKey'] == 'WorkgroupArn' and x['ParameterValue'] == arn
        for x in stack['Parameters']), 'Review stack and workgroup')
    old = cf.get_template(StackName=w.perms.MAIN, TemplateStage='Original')['TemplateBody']
    if isinstance(old, str):
        old = json.loads(old)
    template = build.generate()
    require(template == json.loads(build.read('infrastructure/workflow.json')), 'Rebuild workflow')
    previous = copy.deepcopy(template)
    if copy_probe:
        previous['Resources']['Workflow']['Properties']['DefinitionString'] = build.definition(include_copy=False)
        role = previous['Resources']['WorkflowRole']['Properties']
        role['Policies'][0]['PolicyDocument']['Statement'][-2]['Action'].remove('redshift-data:BatchExecuteStatement')
    else:
        previous['Resources']['Workflow']['Properties']['DefinitionString'] = build.definition(False)
    require(old in (previous, template), 'Unexpected stack template')
    live = json.loads(sf.describe_state_machine(stateMachineArn=w.ARN)['definition'])
    require(json.loads(w.resolved(old, live)) == live, 'Unexpected live workflow')
    target = w.resolved(template, live)
    check = sf.validate_state_machine_definition(definition=target, type='STANDARD')
    require(check['result'] == 'OK', str(check.get('diagnostics')))
    deployed = template == old and live == json.loads(target)
    if copy_probe:
        return deployed
    print('WORKFLOW_CALL_PREVIEW_OK', 'DEPLOYED' if deployed else 'UPDATE_REQUIRED')
    return deployed


def run(session, action):
    require(action in ('preview', 'start', 'status'), 'Invalid action')
    sf = session.client('stepfunctions')
    if action == 'status':
        return status(sf)
    deployed = prepare(session, sf)
    if action == 'start':
        require(deployed, 'Deploy the reviewed workflow change first')
        result = sf.start_execution(stateMachineArn=w.ARN, name=NAME, input=PAYLOAD)
        print('WORKFLOW_CALL_STARTED', result['executionArn'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview', 'start', 'status'])
    args = parser.parse_args()
    import boto3
    run(boto3.Session(region_name=REGION), args.action)
