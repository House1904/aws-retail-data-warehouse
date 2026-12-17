import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import workflow_identity as w


class WorkflowIdentityTests(unittest.TestCase):
    def setUp(self):
        self.doc = w.build.generate()
        self.res = self.doc['Resources']
        self.role = self.res['WorkflowRole']['Properties']
        self.flow = json.loads(self.res['Workflow']['Properties']['DefinitionString'])
        self.states = self.flow['States']

    def test_route(self):
        route = self.states[self.flow['StartAt']]
        self.assertEqual(route['Default'], 'ValidateManifest')
        self.assertEqual(route['Choices'][0]['Next'], 'Initialize')
        self.assertEqual(route['Choices'][0]['And'], [
            {'Variable': '$$.Execution.Name', 'StringEquals': 'workflow-identity-v1'},
            {'Variable': '$.identity_probe', 'IsPresent': True},
            {'Variable': '$.identity_probe', 'BooleanEquals': True},
            {'Variable': '$.batch_id', 'IsPresent': False}])

    def test_original_flow(self):
        for name, state in json.loads(w.build.read('step-functions/validate.asl.json'))['States'].items():
            self.assertEqual(self.states[name], state)

    def test_fixed_sql(self):
        self.assertEqual(self.states['Submit']['Parameters']['Sql'],
            'SELECT CAST(current_database() AS VARCHAR(128)) AS db_name, CAST(current_user AS VARCHAR(128)) AS db_user')
        self.assertNotIn('Sql.$', self.states['Submit']['Parameters'])
        self.assertTrue(self.states['Connected']['End'])

    def test_role(self):
        policy = self.role['Policies'][0]['PolicyDocument']['Statement']
        self.assertEqual(policy[-2]['Resource'], {'Ref': 'WorkgroupArn'})
        self.assertEqual(self.doc['Parameters']['WorkgroupArn']['Type'], 'String')
        self.assertNotIn('secretsmanager', json.dumps(self.role).lower())
        trust = self.role['AssumeRolePolicyDocument']['Statement'][0]['Condition']
        self.assertTrue(trust['ArnEquals']['aws:SourceArn']['Fn::Sub'].endswith(':ws-retail-workflow'))

    def test_drift(self):
        w.compare(self.doc, w.build.generate())
        self.res['Reader']['Properties']['Timeout'] = 99
        with self.assertRaises(RuntimeError):
            w.compare(self.doc, w.build.generate())

    def test_status(self):
        sf = Mock()
        sf.describe_execution.return_value = dict(status='SUCCEEDED', input=w.PAYLOAD,
            output=json.dumps(dict(state='REDSHIFT_CONNECTED', database='retail',
                                   db_user='IAMR:main', statement_id='id')))
        with patch.object(w.perms, 'identity', return_value='IAMR:main'), patch('builtins.print') as log:
            w.status(sf)
            log.assert_called_with('WORKFLOW_IDENTITY_OK')
        with patch.object(w.perms, 'identity', return_value='IAMR:other'), self.assertRaises(RuntimeError):
            w.status(sf)

    def test_preview_and_start(self):
        sess = Mock()
        api = sess.client.return_value
        arn = 'arn:aws:redshift-serverless:ap-southeast-1:472158500761:workgroup/unit'
        api.get_workgroup.return_value = {'workgroup': {'workgroupArn': arn}}
        api.get_template.return_value = {'TemplateBody': self.doc}
        api.validate_state_machine_definition.return_value = {'result': 'OK'}
        api.describe_stacks.return_value = {'Stacks': [dict(StackStatus='UPDATE_COMPLETE',
            Parameters=[dict(ParameterKey='WorkgroupArn', ParameterValue=arn)])]}
        live = json.dumps(self.flow)
        for key in ('Validator', 'Reader'):
            live = live.replace('${'+key+'Arn}', f'arn:aws:lambda:{w.REGION}:{w.perms.ACCOUNT}:function:'
                                + self.res[key]['Properties']['FunctionName'])
        api.describe_state_machine.return_value = {'definition': live}
        api.start_execution.return_value = {'executionArn': w.EXECUTION}
        with patch.object(w.perms.dispatch_preflight, 'check'), patch.object(w.perms.db, 'connection'), \
                patch.object(w.perms, 'targets', return_value={w.perms.MAIN:'IAMR:main'}), patch('builtins.print'):
            w.run(sess, 'preview')
            api.start_execution.assert_not_called()
            w.run(sess, 'start')
            api.start_execution.assert_called_once_with(stateMachineArn=w.ARN, input=w.PAYLOAD, name=w.build.PROBE)
