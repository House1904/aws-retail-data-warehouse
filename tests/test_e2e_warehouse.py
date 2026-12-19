import unittest
from unittest.mock import Mock,patch
from infrastructure import e2e_warehouse as w


class WarehouseSandboxTests(unittest.TestCase):
    def setUp(self):
        self.bucket='ws-retail-e2e-storage-scratch-example'
        self.token='9ced45c8-af1b-4968-97f9-6e2f013c755a'
        self.args=dict(ScratchBucket=self.bucket,RunId=self.token,CopyRoleName='ws-retail-redshift-CopyRole-Example')

    def test_plan(self):
        w.run('plan')
        self.assertEqual(list(w.template()['Resources']),['ScratchRead'])

    def test_exact_objects(self):
        statements=w.policy(self.bucket,self.token)['Statement']
        self.assertEqual(len(statements),2)
        self.assertEqual(statements[1]['Action'],'s3:GetObject')
        self.assertEqual(len(set(statements[1]['Resource'])),3)
        for arn in statements[1]['Resource']:
            self.assertIn(self.token,arn)
            self.assertNotIn('*',arn)
            self.assertNotIn('quarantine',arn)

    def test_only_temp(self):
        actual=w.groups(self.bucket,self.token)
        original=w.wh.plan()
        for k in original:
            if k!='B004':
                self.assertEqual(actual[k],original[k])
        self.assertEqual(actual['B004'][7:],original['B004'][3:])
        self.assertNotIn('FROM stg.',str(actual['B004']))
        copies=[x for x in actual['B004'] if x.startswith('COPY ')]
        self.assertEqual(len(copies),3)
        for sql,t in zip(copies,w.TABLES):
            self.assertTrue(sql.startswith('COPY #wh15_stg_'+t+' '))
            self.assertIn(w.path(t,self.token),sql)
        for t in w.TABLES:
            self.assertIn(w.identity.EXPECTED[t],str(actual['B004']))

    def test_bad_s3(self):
        for bucket,token in [('ws-retail-validated-123',self.token),(self.bucket,"run'"),(self.bucket,self.token+'/')]:
            with self.assertRaises(RuntimeError):
                w.groups(bucket,token)

    def test_collision(self):
        with self.assertRaisesRegex(RuntimeError,'Existing policy'):
            w.access(Mock(),self.args,True)

    @patch.object(w,'bindings')
    @patch.object(w,'access')
    def test_preview_no_sql(self,access,bindings):
        bindings.return_value=self.args
        session=Mock()
        w.run('preview',session)
        session.client.assert_not_called()
        access.assert_called_once_with(session,self.args,True)

    @patch.object(w.etl.storage.gate.access.a,'template')
    def test_grant_drift(self,check):
        session=Mock()
        client=session.client.return_value
        client.describe_stacks.return_value={'Stacks':[{'Parameters':[
            dict(ParameterKey=k,ParameterValue=v) for k,v in self.args.items()]}]}
        client.get_role_policy.return_value={'PolicyDocument':{'Statement':[]}}
        with self.assertRaisesRegex(RuntimeError,'COPY permissions'):
            w.access(session,self.args,False)

    @patch.object(w,'bindings')
    @patch.object(w,'access')
    def test_verify_no_sql(self,access,bindings):
        bindings.return_value=self.args
        session=Mock()
        w.run('verify',session)
        session.client.assert_not_called()
        access.assert_called_once_with(session,self.args,False)
