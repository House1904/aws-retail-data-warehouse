import json
import unittest
from unittest.mock import MagicMock
from infrastructure import redshift_setup as rs

RES = json.loads(rs.TEMPLATE.read_text())['Resources']
IDS = ['subnet-'+x for x in 'abc']


def network():
    return [dict(SubnetId=x, AvailabilityZone=x[-1], VpcId='vpc', State='available',
                 AvailableIpAddressCount=4091) for x in IDS]


class RedshiftTests(unittest.TestCase):
    def test_preview_only(self):
        session = MagicMock()
        api = session.client.return_value
        api.describe_subnets.return_value = dict(Subnets=network())
        api.create_change_set.return_value = dict(Id='preview')
        api.describe_change_set.return_value = dict(Status='CREATE_COMPLETE')
        with unittest.mock.patch('builtins.print'):
            rs.preview(session, 'vpc', IDS)
        args = api.create_change_set.call_args.kwargs
        self.assertEqual(args['ChangeSetType'], 'CREATE')
        self.assertEqual(args['Parameters'][1]['ParameterValue'], ','.join(IDS))
        api.execute_change_set.assert_not_called()

    def test_wrong_network(self):
        for k, v in [('VpcId','other'), ('AvailabilityZone','b'), ('State','pending'),
                     ('AvailableIpAddressCount',0)]:
            rows = network()
            rows[0][k] = v
            with self.assertRaises(RuntimeError):
                rs.parameters('vpc', IDS, rows)

    def test_private(self):
        w = RES['WarehouseWorkgroup']['Properties']
        self.assertFalse(w['PubliclyAccessible'])
        self.assertEqual((w['BaseCapacity'],w['MaxCapacity']), (4,8))
        self.assertNotIn('SecurityGroupIngress', RES['WarehouseSG']['Properties'])
        self.assertEqual(len(RES), 4)

    def test_managed(self):
        ns = RES['WarehouseNamespace']['Properties']
        self.assertTrue(ns['ManageAdminPassword'])
        self.assertNotIn('AdminUserPassword', ns)
        self.assertEqual(ns['IamRoles'], [ns['DefaultIamRoleArn']])

    def test_readonly(self):
        role = RES['CopyRole']['Properties']
        grants = role['Policies'][0]['PolicyDocument']['Statement']
        self.assertEqual({a for g in grants for a in g['Action']},
                         {'s3:GetObject','s3:ListBucket','s3:GetBucketLocation'})
        self.assertIn('/tables/*', json.dumps(grants))
        self.assertNotIn('ws-retail-raw', json.dumps(grants))

    def test_limit_twice(self):
        api = MagicMock()
        saved = []
        api.list_usage_limits.side_effect = lambda **kw: dict(usageLimits=saved)
        api.create_usage_limit.side_effect = lambda **kw: saved.append(dict(kw, usageLimitId='id'))
        with unittest.mock.patch('builtins.print'):
            rs.limit(api, 'arn')
            rs.limit(api, 'arn')
        api.create_usage_limit.assert_called_once_with(resourceArn='arn', usageType='serverless-compute',
                                                       period='daily', amount=4, breachAction='deactivate')

    def test_list_by_arn_only(self):
        api = MagicMock()
        api.list_usage_limits.return_value = dict(usageLimits=[
            dict(resourceArn='arn', usageType='serverless-compute', period='daily',
                 amount=4, breachAction='deactivate', usageLimitId='id')])
        with unittest.mock.patch('builtins.print'):
            rs.limit(api, 'arn')
        api.list_usage_limits.assert_called_once_with(resourceArn='arn')
        api.create_usage_limit.assert_not_called()

    def test_daily_compute_on_second_page(self):
        api = MagicMock()
        api.list_usage_limits.side_effect = [
            dict(usageLimits=[dict(period='daily', usageType='cross-region-datasharing'),
                              dict(period='monthly', usageType='serverless-compute')],
                 nextToken='nextpage'),
            dict(usageLimits=[dict(resourceArn='arn', usageType='serverless-compute',
                                   period='daily', amount=4, breachAction='deactivate',
                                   usageLimitId='id')])]
        with unittest.mock.patch('builtins.print'):
            rs.limit(api, 'arn')
        self.assertEqual(api.list_usage_limits.call_args_list, [
            unittest.mock.call(resourceArn='arn'),
            unittest.mock.call(resourceArn='arn', nextToken='nextpage')])
        api.create_usage_limit.assert_not_called()

    def test_existing_limit(self):
        api = MagicMock()
        api.list_usage_limits.return_value = dict(usageLimits=[dict(period='daily', amount=1, usageType='serverless-compute')])
        with self.assertRaises(RuntimeError):
            rs.limit(api, 'arn')
        api.create_usage_limit.assert_not_called()
        api.update_usage_limit.assert_not_called()
