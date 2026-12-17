"""Check the actual workflow principal before designing database grants."""
import argparse
import copy
import json

from infrastructure import build_workflow as build, redshift_permissions as perms
from redshift.reconcile_b001 import REGION, require

ARN = perms.PREFIX + perms.MAIN
EXECUTION = ARN.replace(':stateMachine:', ':execution:') + ':' + build.PROBE
PAYLOAD = '{"identity_probe":true}'


def resolved(template, live):
    props = template['Resources']['Workflow']['Properties']
    definition = props['DefinitionString']
    for key in ('ValidatorArn', 'ReaderArn'):
        state = 'ValidateManifest' if key == 'ValidatorArn' else 'ReadQualityReport'
        resource = live['States'][state]['Resource']
        name = template['Resources'][key[:-3]]['Properties']['FunctionName']
        require(resource == f'arn:aws:lambda:{REGION}:{perms.ACCOUNT}:function:{name}',
                'Unexpected Lambda for '+key)
        definition = definition.replace('${'+key+'}', resource)
    return definition


def compare(old, proposed):
    prior = copy.deepcopy(proposed)
    del prior['Parameters']
    role = prior['Resources']['WorkflowRole']['Properties']
    del role['AssumeRolePolicyDocument']['Statement'][0]['Condition']
    del role['Policies'][0]['PolicyDocument']['Statement'][-2:]
    prior['Resources']['Workflow']['Properties']['DefinitionString'] = build.read(
        'step-functions/validate.asl.json')
    require(old in (prior, proposed), 'Unexpected deployed template. Review before update.')


def status(sf):
    result = sf.describe_execution(executionArn=EXECUTION)
    print('WORKFLOW_IDENTITY_EXECUTION', result['status'])
    if result['status'] == 'RUNNING':
        return
    require(result['status'] == 'SUCCEEDED', str((result.get('error'), result.get('cause'))))
    require(json.loads(result['input']) == json.loads(PAYLOAD), 'Unexpected probe input')
    output = json.loads(result['output'])
    user = perms.identity(perms.MAIN, sf.describe_state_machine(stateMachineArn=ARN))
    require(output.get('state') == 'REDSHIFT_CONNECTED' and output.get('database') == perms.db.DB
            and output.get('db_user') == user and output.get('statement_id'), 'Wrong SQL identity')
    print(json.dumps(output, indent=2))
    print('WORKFLOW_IDENTITY_OK')


def run(session, action):
    require(action in ('preview', 'start', 'status'), 'Invalid action')
    sf = session.client('stepfunctions')
    if action == 'status':
        return status(sf)
    perms.dispatch_preflight.check(session)
    users = perms.targets(sf)
    rs = session.client('redshift-serverless')
    perms.db.connection(rs)
    wg = rs.get_workgroup(workgroupName=perms.db.WG)['workgroup']['workgroupArn']
    cf = session.client('cloudformation')
    old = cf.get_template(StackName=perms.MAIN, TemplateStage='Original')['TemplateBody']
    if isinstance(old, str):
        old = json.loads(old)
    template = build.generate()
    require(template == json.loads(build.read('infrastructure/workflow.json')), 'Rebuild workflow')
    compare(old, template)
    live = json.loads(sf.describe_state_machine(stateMachineArn=ARN)['definition'])
    definition = resolved(template, live)
    require(live == json.loads(resolved(old, live)), 'Unexpected live definition')
    check = sf.validate_state_machine_definition(definition=definition, type='STANDARD')
    require(check['result'] == 'OK', str(check.get('diagnostics')))
    print('WORKGROUP_ARN', wg)
    print('EXPECTED_DB_USER', users[perms.MAIN])
    print('WORKFLOW_IDENTITY_PREVIEW_OK')
    if action == 'preview':
        return
    stack = cf.describe_stacks(StackName=perms.MAIN)['Stacks'][0]
    require(stack['StackStatus'] == 'UPDATE_COMPLETE' and old == template and
            any(x['ParameterKey'] == 'WorkgroupArn' and x['ParameterValue'] == wg
                for x in stack['Parameters']), 'Review deployed stack')
    require(live == json.loads(definition), 'Identity route not deployed')
    result = sf.start_execution(stateMachineArn=ARN, name=build.PROBE, input=PAYLOAD)
    print('WORKFLOW_IDENTITY_STARTED', result['executionArn'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['preview', 'start', 'status'])
    args = parser.parse_args()
    import boto3
    run(boto3.Session(region_name=REGION), args.action)
