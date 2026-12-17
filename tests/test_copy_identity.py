import unittest
from unittest.mock import Mock, patch
from redshift import copy_identity as c

RUN = 'b2b0e8b2-c0c6-45be-a8e1-f5869daa4e40'
USER = 'IAMR:ws-retail-workflow-WorkflowRole-ABC'
ROLE = 'ws-retail-redshift-CopyRole-abc'
ARN = f'arn:aws:iam::{c.ACCOUNT}:role/{ROLE}'
REPORT = dict(run=RUN, batch_id='B004', files=[
    dict(table=t, rows=1, bytes=100, key=f'tables/{t}/batch_partition=B004/run={RUN}/part-00000.parquet')
    for t in c.base.TABLES])


class CopyIdentityTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.api = self.session.client.return_value
        self.api.describe_stack_resource.return_value = {'StackResourceDetail': dict(
            PhysicalResourceId=ROLE, ResourceType='AWS::IAM::Role')}
        self.api.get_namespace.return_value = {'namespace': {'defaultIamRoleArn': ARN}}
        self.api.batch_execute_statement.return_value = {'Id':'sid'}
        for obj, name, value in [(c.access,'run',True),(c.access.p,'targets',{c.access.p.MAIN:USER}),
            (c.base,'sources', REPORT), (c.base.db,'connection',{}), (c.base.db,'wait',None),
            (c.base.history,'verify_storage',None), (c.base.dispatch_preflight,'check',None),
            (c.access,'read',[[{'booleanValue':True},{'stringValue':'t'}]])]:
            ctx = patch.object(obj,name,return_value=value)
            ctx.start()
            self.addCleanup(ctx.stop)
        ctx = patch('builtins.print')
        self.log = ctx.start()
        self.addCleanup(ctx.stop)

    def test_scoped_sql(self):
        sql = c.statements(REPORT, USER)
        self.assertEqual(len(sql),12)
        self.assertEqual(sql[:2],[f"SET LOCAL SESSION AUTHORIZATION '{USER}'",'CALL ws_etl.sp_access_probe()'])
        for t in c.base.TABLES:
            self.assertEqual(sum(s.startswith('COPY ws_identity_'+t+' FROM ') for s in sql),1)
        for word in ('stg.', 'dw.', 'audit.', 'GRANT ', 'REVOKE ', 'TRUNCATE ', 'DISTSTYLE AUTO'):
            self.assertNotIn(word,' '.join(sql))

    def test_role_mismatch(self):
        self.api.get_namespace.return_value['namespace']['defaultIamRoleArn']='other'
        with self.assertRaises(RuntimeError):
            c.run(self.session,'probe',RUN)
        self.api.batch_execute_statement.assert_not_called()

    def test_wrong_principal(self):
        with self.assertRaises(RuntimeError):
            c.statements(REPORT,'wsadmin')

    def test_preview(self):
        c.run(self.session,'preview',RUN)
        self.api.batch_execute_statement.assert_not_called()
        self.log.assert_any_call('COPY_IDENTITY_PLAN_OK',RUN,12,'statements')

    def test_blocked(self):
        for rights in [(False,True),(True,False),(False,False)]:
            c.access.read.return_value=[[{'booleanValue':x} for x in rights]]
            c.run(self.session,'preview',RUN)
            with self.assertRaises(RuntimeError):
                c.run(self.session,'probe',RUN)
        self.api.batch_execute_statement.assert_not_called()

    def test_changed_evidence(self):
        c.base.sources.side_effect=[REPORT,{}]
        with self.assertRaises(RuntimeError):
            c.run(self.session,'probe',RUN)
        self.api.batch_execute_statement.assert_not_called()

    def test_probe(self):
        c.run(self.session,'probe',RUN)
        self.api.batch_execute_statement.assert_called_once_with(Sqls=c.statements(REPORT,USER),
                                                               StatementName='ws-b004-copy-identity')
        self.assertEqual(c.base.history.verify_storage.call_count,2)

    def test_no_apply(self):
        with self.assertRaises(RuntimeError):
            c.run(self.session,'apply',RUN)
