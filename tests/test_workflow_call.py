import json
import unittest
from unittest.mock import Mock, patch

from infrastructure import workflow_call as c


class CallTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.api = self.session.client.return_value
        self.flow = json.loads(c.build.definition())
        self.states = self.flow['States']
        self.output = dict(state='PROCEDURE_CALLED', database='retail', status='FINISHED',
                           sql='CALL ws_etl.sp_access_probe()', statement_id='test')
        self.log = patch('builtins.print')
        self.log.start()
        self.addCleanup(self.log.stop)

    def test_original_routes(self):
        self.flow = json.loads(c.build.definition(include_copy=False))
        self.states = self.flow['States']
        self.states['RouteIdentity']['Choices'].pop()
        for key in json.loads(c.build.read('step-functions/procedure_probe.asl.json'))['States']:
            del self.states[key]
        self.assertEqual(self.flow, json.loads(c.build.definition(False)))

    def test_reserved_route(self):
        self.assertEqual(self.states['RouteIdentity']['Choices'][1], {
            'And': [{'Variable': '$$.Execution.Name', 'StringEquals': 'workflow-call-v1'},
                    {'Variable': '$.procedure_probe', 'IsPresent': True},
                    {'Variable': '$.procedure_probe', 'BooleanEquals': True},
                    {'Variable': '$.batch_id', 'IsPresent': False}], 'Next': 'PrepareCall'})

    def test_fixed_query(self):
        self.assertEqual(self.states['SubmitCall']['Parameters'], dict(
            WorkgroupName='ws-retail-wg', Database='retail', Sql=self.output['sql'],
            StatementName='ws-retail-procedure-probe', **{'ClientToken.$': '$.token'}))
        self.assertNotIn('ResultPath', self.states['PrepareCall'])

    def test_terminal_status(self):
        choice = self.states['CheckCall']
        self.assertEqual(choice['Default'], 'CallFailed')
        self.assertEqual(self.states['CallFailed']['Type'], 'Fail')
        self.assertEqual([x['StringEquals'] for x in choice['Choices'] if x['Next']=='CallComplete'],
                         ['FINISHED'])
        self.assertTrue(self.states['CallComplete']['End'])

    def test_missing_schema(self):
        with patch.object(c.access, 'run', return_value=False), self.assertRaises(RuntimeError):
            c.run(self.session, 'start')
        self.api.start_execution.assert_not_called()

    def test_stack_versions(self):
        api = self.api
        api.describe_stacks.return_value = {'Stacks':[dict(StackStatus='UPDATE_COMPLETE',
            Parameters=[dict(ParameterKey='WorkgroupArn', ParameterValue='wg')])]}
        api.get_workgroup.return_value = {'workgroup': {'workgroupArn':'wg'}}
        api.validate_state_machine_definition.return_value = {'result':'OK'}
        api.start_execution.return_value = {'executionArn':c.EXECUTION}
        for updated in (False, True):
            doc = c.build.generate()
            props = doc['Resources']['Workflow']['Properties']
            props['DefinitionString'] = c.build.definition(updated)
            live = props['DefinitionString']
            for key in ('Validator', 'Reader'):
                name = doc['Resources'][key]['Properties']['FunctionName']
                live = live.replace('${'+key+'Arn}', f'arn:aws:lambda:{c.REGION}:{c.w.perms.ACCOUNT}:function:{name}')
            api.get_template.return_value = {'TemplateBody':doc}
            api.describe_state_machine.return_value = {'definition':live}
            with patch.object(c.access, 'run', return_value=True):
                c.run(self.session, 'preview')
                api.start_execution.assert_not_called()
                if not updated:
                    with self.assertRaises(RuntimeError):
                        c.run(self.session, 'start')
                else:
                    c.run(self.session, 'start')
                    api.start_execution.assert_called_once_with(stateMachineArn=c.w.ARN,
                                                               name=c.NAME, input=c.PAYLOAD)

    def test_success(self):
        self.api.describe_execution.return_value = dict(status='SUCCEEDED', input=c.PAYLOAD,
                                                        output=json.dumps(self.output))
        c.run(self.session, 'status')
        self.api.describe_execution.assert_called_once_with(executionArn=c.EXECUTION)
        self.api.start_execution.assert_not_called()

    def test_error_or_mismatch(self):
        for key, value in [('database','dev'), ('status','FAILED'), ('sql','SELECT 1'), ('statement_id','')]:
            self.api.describe_execution.return_value = dict(status='SUCCEEDED', input=c.PAYLOAD,
                output=json.dumps(dict(self.output, **{key:value})))
            with self.assertRaises(RuntimeError):
                c.run(self.session, 'status')
        self.api.describe_execution.return_value = dict(status='FAILED')
        with self.assertRaises(RuntimeError):
            c.run(self.session, 'status')
