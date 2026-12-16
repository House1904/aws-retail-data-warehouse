import unittest
from unittest.mock import MagicMock, patch
from redshift import setup_schema as setup


class SchemaTests(unittest.TestCase):
    def test_ddl(self):
        sql, tables = setup.plan(setup.DDL.read_text())
        self.assertEqual((len(sql), len(tables), sum(map(len,tables.values()))), (29,26,210))
        self.assertTrue(all(s.startswith('CREATE ') for s in sql))

    def test_refuse_extra_sql(self):
        with self.assertRaises(ValueError):
            setup.plan(setup.DDL.read_text()+'; DROP TABLE stg.sales;')

    def test_limit_and_secret(self):
        rs = MagicMock()
        rs.get_workgroup.return_value = dict(workgroup=dict(namespaceName=setup.NS,status='AVAILABLE',
            publiclyAccessible=False,baseCapacity=4,maxCapacity=8,workgroupArn='wg'))
        rs.get_namespace.return_value = dict(namespace=dict(dbName='retail',status='AVAILABLE',
            adminPasswordSecretArn='secret'))
        rs.list_usage_limits.return_value = dict(usageLimits=[])
        with self.assertRaises(RuntimeError):
            setup.connection(rs)
        rs.list_usage_limits.assert_called_once_with(resourceArn='wg')
        rs.list_usage_limits.return_value = dict(usageLimits=[dict(usageType='serverless-compute',
            period='daily',amount=4,breachAction='deactivate')])
        self.assertEqual(setup.connection(rs)['SecretArn'], 'secret')

    @patch('builtins.print')
    def test_rollback(self, _):
        api = MagicMock()
        api.describe_statement.return_value = dict(Status='FAILED', Error='DDL error')
        with self.assertRaisesRegex(RuntimeError, 'DDL error'):
            setup.wait(api, 'id')

    @patch('builtins.print')
    def test_verify_pages_and_order(self, _):
        api = MagicMock()
        api.execute_statement.return_value = dict(Id='id')
        api.describe_statement.return_value = dict(Status='FINISHED')
        api.get_paginator.return_value.paginate.return_value = [
            dict(Records=[[dict(stringValue=x) for x in ('stg','store',col)]])
            for col in ('store_id','location')]
        setup.verify(api, {}, {'stg.store':['store_id','location']})
        with self.assertRaises(RuntimeError):
            setup.verify(api, {}, {'stg.store':['location','store_id']})
        api.batch_execute_statement.assert_not_called()
