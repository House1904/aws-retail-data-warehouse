import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import redshift_permissions as p


class PermissionsTests(unittest.TestCase):
    def setUp(self):
        self.sf = Mock()
        self.info = {p.PREFIX+n: dict(status='ACTIVE', type='STANDARD',
                     roleArn=f'arn:aws:iam::{p.ACCOUNT}:role/{n}-{role}-Ab1')
                     for n, role in p.ROLES.items()}
        self.sf.describe_state_machine.side_effect = lambda stateMachineArn: self.info[stateMachineArn]
        self.sf.describe_execution.return_value = dict(status='SUCCEEDED', output=json.dumps(dict(
            state='REDSHIFT_CONNECTED', database='retail', db_user='IAMR:'+p.CHECK+'-CheckRole-Ab1')))
        self.users = p.targets(self.sf)
        self.checks = p.inventory()
        self.row = [dict(stringValue=self.users[p.CHECK])] + [dict(booleanValue=False)]*163

    def test_inventory(self):
        self.assertEqual(len(self.checks), 162)
        self.assertEqual(len(set(self.checks)), 162)
        sql = p.query(self.users, self.checks)
        self.assertEqual(sql.count('has_table_privilege('), 156)
        self.assertTrue(sql.startswith('SELECT '))
        self.assertNotIn(';', sql)
        self.assertIn(' FROM pg_user WHERE ', sql)

    def test_identity_changed(self):
        self.info[p.PREFIX+p.CHECK]['roleArn'] += 'x'
        with self.assertRaises(RuntimeError):
            p.targets(self.sf)

    def test_role_swap(self):
        self.info[p.PREFIX+p.MAIN] = self.info[p.PREFIX+p.CHECK]
        with self.assertRaises(RuntimeError):
            p.targets(self.sf)

    def test_invalid_name(self):
        self.users[p.MAIN] += "'"
        with self.assertRaises(RuntimeError):
            p.query(self.users, self.checks)

    def test_absent_workflow(self):
        with patch('builtins.print') as out:
            p.report(self.users, self.checks, [self.row])
            out.assert_any_call(p.MAIN, 'DB_USER_NOT_FOUND', self.users[p.MAIN])

    def test_missing_check_role(self):
        with self.assertRaises(RuntimeError):
            p.report(self.users, self.checks, [])

    def test_excess_or_unknown(self):
        for i, value in [(1, dict(booleanValue=True)), (2, dict(stringValue='t')),
                         (5, dict(isNull=True))]:
            row = self.row.copy()
            row[i] = value
            with patch('builtins.print'), self.assertRaises(RuntimeError):
                p.report(self.users, self.checks, [row])

    def test_preview_no_sql(self):
        session = Mock()
        session.client.return_value = self.sf
        with patch.object(p.dispatch_preflight, 'check'), patch.object(p.db, 'connection'), patch('builtins.print'):
            p.run(session, 'preview')
        self.sf.execute_statement.assert_not_called()

    def test_audit(self):
        session = Mock()
        session.client.return_value = self.sf
        self.sf.execute_statement.return_value = dict(Id='test-id')
        self.sf.get_statement_result.return_value = dict(Records=[self.row])
        with patch.object(p.dispatch_preflight, 'check'), patch.object(p.db, 'connection', return_value={}), \
                patch.object(p.db, 'wait'), patch('builtins.print'):
            p.run(session, 'audit')
        self.sf.execute_statement.assert_called_once_with(Sql=p.query(self.users, self.checks))
