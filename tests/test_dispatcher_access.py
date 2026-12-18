import json
import unittest
from unittest.mock import patch, Mock
from infrastructure import dispatcher_access as b


class DispatcherAccessTests(unittest.TestCase):
    def test_only_bindings_and_role(self):
        doc = b.plan()
        rs = doc['Resources']
        env = rs['Dispatcher']['Properties']['Environment']['Variables']
        self.assertEqual(env.pop('ACCOUNT'), {'Ref':'AWS::AccountId'})
        self.assertEqual(env.pop('WORKFLOW_ARN'), b.a.workflow.ARN)
        self.assertEqual(env.pop('QUEUE_URL'), b.URL)
        stmts = rs['DispatcherRole']['Properties']['Policies'][0]['PolicyDocument']['Statement']
        self.assertEqual(stmts[-6:], b.grants())
        del stmts[-6:]
        self.assertEqual(doc,b.a.dispatcher.local())

    def test_key_limits(self):
        lock, state = b.grants()[:2]
        for stmt,key in [(lock,'LOCK#PIPELINE'),(state,'STATE#PIPELINE')]:
            self.assertEqual(stmt['Condition']['ForAllValues:StringEquals']['dynamodb:LeadingKeys'],[key])
            self.assertTrue(stmt['Resource'].endswith(':table/ws-retail-control'))
        self.assertEqual(state['Condition']['StringEquals'],{'dynamodb:EnclosingOperation':'TransactWriteItems'})
        self.assertEqual(state['Action'],['dynamodb:PutItem','dynamodb:UpdateItem'])

    def test_scope(self):
        q,s3,start,desc = b.grants()[2:]
        self.assertNotIn('*',json.dumps(b.grants()))
        self.assertEqual(q['Resource'], b.a.QUEUE+'manifests')
        self.assertEqual(q['Action'],['sqs:ReceiveMessage','sqs:DeleteMessage'])
        self.assertEqual(s3['Action'],['s3:GetObjectVersion'])
        self.assertEqual(len(s3['Resource']),5)
        self.assertEqual(start['Resource'],b.ENV['WORKFLOW_ARN'])
        self.assertEqual(len(desc['Resource']),5)
        for batch, sha in b.a.pre.r.APPROVED.items():
            self.assertIn(f'arn:aws:s3:::{b.a.pre.RAW}/{batch}/manifest.json',s3['Resource'])
            self.assertIn(b.a.workflow.ARN.replace(':stateMachine:',':execution:')+':ws-'+batch+'-'+sha,
                          desc['Resource'])

    def test_preview_checks_previous(self):
        with patch.object(b.a,'audit') as audit:
            b.run('preview', 'session')
            audit.assert_called_once_with('session')

    def test_verify_checks_new(self):
        with patch.object(b.a,'check') as check:
            b.run('verify','session')
            check.assert_called_once_with('session',b.generate(),b.a.workflow.build.generate(),b.ENV,b.grants())

    def test_remove_transaction_guard(self):
        iam = Mock()
        iam.list_role_policies.return_value = dict(PolicyNames=['DispatcherRoleAccess'])
        iam.list_attached_role_policies.return_value = dict(AttachedPolicies=[])
        stmts = b.generate()['Resources']['DispatcherRole']['Properties']['Policies'][0]['PolicyDocument']['Statement']
        for s in stmts[:2]:
            s['Resource']=b.grants()[0]['Resource']
        stmts[2]['Resource']=b.grants()[3]['Resource']
        stmts[3]['Resource']=f'arn:aws:logs:{b.a.REGION}:{b.a.ACCOUNT}:log-group:/aws/lambda/{b.a.STACK}:*'
        iam.get_role_policy.return_value = dict(PolicyDocument=dict(Statement=stmts))
        b.a.policy(iam,'role/test',b.grants())
        del stmts[5]['Condition']['StringEquals']
        with self.assertRaises(RuntimeError):
            b.a.policy(iam,'role/test',b.grants())

    def test_no_live_command(self):
        with self.assertRaises(RuntimeError):
            b.run('activate')
