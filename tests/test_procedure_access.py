import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import procedure_access as a

USER = 'IAMR:ws-retail-workflow-WorkflowRole-ABC123'
USERS = {a.p.MAIN: USER, a.p.CHECK: 'IAMR:check'}
F, T = {'booleanValue': False}, {'booleanValue': True}


class AccessTests(unittest.TestCase):
    def setUp(self):
        self.s = Mock()
        self.api = self.s.client.return_value
        self.api.describe_execution.return_value = dict(status='SUCCEEDED', input=a.w.PAYLOAD,
            output=json.dumps(dict(state='REDSHIFT_CONNECTED', database='retail', db_user=USER, statement_id='x')))
        self.api.batch_execute_statement.return_value = {'Id': 'sid'}
        for obj, name, value in [(a.p.dispatch_preflight, 'check', None), (a.p, 'targets', USERS),
                                 (a.p.db, 'connection', {}), (a.p.db, 'wait', None)]:
            self.enter_patch(patch.object(obj, name, return_value=value))
        self.enter_patch(patch('builtins.print'))
        self.read = self.enter_patch(patch.object(a, 'read'))
        self.base = [[{'stringValue': u}]+[F]*163 for u in USERS.values()]
        self.obj = [[{'stringValue': a.plan(USER)[2]}, F, {'longValue': 0}]]
        self.rights = [[{'stringValue': USER}, F, T, F], [{'stringValue': 'IAMR:check'}, F, F, F]]
        self.new = [[{'longValue': 0}]]
        self.old = [[{'longValue': 1}]]

    def enter_patch(self, manager):
        self.addCleanup(manager.stop)
        return manager.start()

    def test_grants(self):
        ddl, probe, body = a.plan(USER)
        self.assertEqual([s for s in ddl if s.startswith('GRANT')], [
            f'GRANT USAGE ON SCHEMA ws_etl TO "{USER}"',
            f'GRANT EXECUTE ON PROCEDURE ws_etl.sp_access_probe() TO "{USER}"'])
        self.assertIn('SECURITY INVOKER', ddl[2])
        self.assertIn('current_user', body)
        self.assertEqual(probe, [f"SET LOCAL SESSION AUTHORIZATION '{USER}'", 'CALL ws_etl.sp_access_probe()'])

    def test_invalid_user(self):
        for u in ('wsadmin', 'IAMR:check', USER+"'", USER+'"'):
            with self.assertRaises(RuntimeError):
                a.plan(u)

    def test_preview(self):
        self.read.side_effect = [self.base, self.new]
        a.run(self.s, 'preview')
        self.api.batch_execute_statement.assert_not_called()

    def test_atomic(self):
        self.read.side_effect = [self.base, self.new, self.obj, self.rights, self.base]
        a.run(self.s, 'apply')
        ddl, probe, _ = a.plan(USER)
        self.api.batch_execute_statement.assert_called_once_with(Sqls=ddl+probe)

    def test_existing(self):
        self.read.side_effect = [self.base, self.old, self.obj, self.rights]
        a.run(self.s, 'apply')
        self.api.batch_execute_statement.assert_called_once_with(Sqls=a.plan(USER)[1])

    def test_verify_missing(self):
        self.read.side_effect = [self.base, self.new]
        with self.assertRaises(RuntimeError):
            a.run(self.s, 'verify')
        self.api.batch_execute_statement.assert_not_called()

    def test_wrong_definition(self):
        self.obj[0][1] = T
        self.read.side_effect = [self.base, self.old, self.obj]
        with self.assertRaises(RuntimeError):
            a.run(self.s, 'apply')
        self.api.batch_execute_statement.assert_not_called()

    def test_privilege_leak(self):
        self.rights[1][2] = T
        self.read.side_effect = [self.base, self.old, self.obj, self.rights]
        with self.assertRaises(RuntimeError):
            a.run(self.s, 'verify')
        self.api.batch_execute_statement.assert_not_called()

    def test_missing_user(self):
        self.read.return_value = self.base[1:]
        with self.assertRaises(RuntimeError):
            a.run(self.s, 'apply')
        self.api.batch_execute_statement.assert_not_called()

    def test_wrong_execution(self):
        self.api.describe_execution.return_value['status'] = 'FAILED'
        with self.assertRaises(RuntimeError):
            a.run(self.s, 'apply')
        self.read.assert_not_called()
