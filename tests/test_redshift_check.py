import json
import unittest
from unittest.mock import MagicMock,patch
from infrastructure import redshift_check as c


class RedshiftCheckTests(unittest.TestCase):
    def setUp(self):
        self.doc=c.generate()
        self.resources=self.doc['Resources']
        self.definition=self.resources['RedshiftCheck']['Properties']['DefinitionString']
        self.states=json.loads(self.definition)['States']
        self.session=MagicMock(region_name=c.r.REGION)
        self.api=self.session.client.return_value

    def test_generated(self):
        self.assertEqual(self.doc,json.loads((c.ROOT/'infrastructure/redshift_check.json').read_text()))
        self.assertEqual(set(self.resources),{'CheckRole','RedshiftCheck'})

    def test_fixed_query(self):
        params=self.states['Submit']['Parameters']
        self.assertEqual(params['Database'],'retail')
        self.assertEqual(params['WorkgroupName'],'ws-retail-wg')
        self.assertNotIn('SecretArn',params)
        self.assertEqual([k for k in params if k.endswith('.$')],['ClientToken.$'])
        self.assertEqual(params['Sql'],"SELECT CAST(current_database() AS VARCHAR(128)) AS db_name, CAST(current_user AS VARCHAR(128)) AS db_user")

    def test_iam(self):
        role=self.resources['CheckRole']['Properties']
        rules=role['Policies'][0]['PolicyDocument']['Statement']
        self.assertEqual(rules[0]['Resource'],{'Ref':'WorkgroupArn'})
        self.assertEqual({a for x in rules for a in x['Action']},
            {'redshift-data:ExecuteStatement','redshift-serverless:GetCredentials',
             'redshift-data:DescribeStatement','redshift-data:GetStatementResult'})
        self.assertIn(c.NAME,json.dumps(role['AssumeRolePolicyDocument']))

    def test_status_routes(self):
        branch=self.states['CheckStatus']
        self.assertEqual(branch['Default'],'QueryFailed')
        self.assertEqual({x['StringEquals']:x['Next'] for x in branch['Choices']},
            dict(FINISHED='ReadIdentity',STARTED='WaitForQuery',SUBMITTED='WaitForQuery',PICKED='WaitForQuery'))

    def test_preview(self):
        with patch.object(c,'preview',return_value=(self.api,self.definition)):
            c.run(self.session,'preview')
        self.api.start_execution.assert_not_called()

    def test_drift(self):
        self.api.describe_state_machine.return_value=dict(status='ACTIVE',type='STANDARD',definition='{}')
        with patch.object(c,'preview',return_value=(self.api,self.definition)),self.assertRaises(RuntimeError):
            c.run(self.session,'start')
        self.api.start_execution.assert_not_called()

    @patch('builtins.print')
    def test_start(self,_):
        self.api.describe_state_machine.return_value=dict(status='ACTIVE',type='STANDARD',definition=self.definition)
        with patch.object(c,'preview',return_value=(self.api,self.definition)):
            c.run(self.session,'start')
        kw=self.api.start_execution.call_args.kwargs
        self.assertEqual(kw['input'],'{}')
        self.assertTrue(kw['stateMachineArn'].endswith(':ws-retail-redshift-check'))

    @patch('builtins.print')
    def test_admin(self,_):
        self.api.describe_execution.return_value=dict(status='SUCCEEDED',output=json.dumps(
            dict(state='REDSHIFT_CONNECTED',database='retail',db_user='wsadmin')))
        with self.assertRaises(RuntimeError):
            c.run(self.session,'status')
        self.api.start_execution.assert_not_called()
