import os
import sys
import unittest
from unittest.mock import Mock, patch
from infrastructure import activation_gate as gate
from lambdas import dispatcher


class GateTests(unittest.TestCase):
    def test_plan(self):
        gate.plan()

    def tick(self, mode):
        fake = Mock()
        table = fake.resource.return_value.Table.return_value
        sqs = Mock()
        sqs.receive_message.return_value = {}
        clients = {'sqs':sqs,'s3':Mock(),'dynamodb':Mock(),'stepfunctions':Mock()}
        fake.client.side_effect = clients.__getitem__
        with patch.dict(sys.modules,{'boto3':fake}), patch.dict(os.environ,dict(gate.access.ENV,MODE=mode)):
            result = dispatcher.handler({'action':'tick'},Mock(aws_request_id='offline'))
        clients['stepfunctions'].start_execution.assert_not_called()
        clients['dynamodb'].transact_write_items.assert_not_called()
        sqs.delete_message.assert_not_called()
        return result,table,sqs

    def test_paused(self):
        result,table,sqs = self.tick('PAUSED')
        self.assertEqual(result,{'state':'PAUSED'})
        table.put_item.assert_not_called()
        sqs.receive_message.assert_not_called()

    def test_empty_offline(self):
        result,table,sqs = self.tick('LIVE')
        self.assertEqual(result,{'state':'EMPTY'})
        table.put_item.assert_called_once()
        table.delete_item.assert_called_once()
        sqs.receive_message.assert_called_once()

    def setUp(self):
        self.client = Mock()
        arn = f'arn:aws:redshift-serverless:{gate.REGION}:{gate.ACCOUNT}:workgroup/demo'
        self.wg = dict(workgroupArn=arn,workgroupName=gate.WG,namespaceName='ws-retail-ns',
                       publiclyAccessible=False,status='AVAILABLE',baseCapacity=4,maxCapacity=8)
        self.client.get_workgroup.return_value={'workgroup':self.wg}
        self.limit = dict(resourceArn=arn,usageType='serverless-compute',period='daily',
                          amount=4,breachAction='deactivate')

    def test_pagination(self):
        self.client.list_usage_limits.side_effect=[dict(usageLimits=[],nextToken='second'),
                                                    dict(usageLimits=[self.limit])]
        gate.compute(self.client)
        self.client.list_usage_limits.assert_called_with(resourceArn=self.limit['resourceArn'],nextToken='second')

    def test_wrong_limit(self):
        for limits in ([],[dict(self.limit,amount=8)],[dict(self.limit,breachAction='log')]):
            self.client.list_usage_limits.return_value=dict(usageLimits=limits)
            with self.assertRaises(RuntimeError):
                gate.compute(self.client)

    def test_public(self):
        self.wg['publiclyAccessible']=True
        with self.assertRaises(RuntimeError):
            gate.compute(self.client)

    def test_alarm(self):
        with patch.object(gate.dashboard.alarms,'inventory',return_value={}), patch.object(
                gate.dashboard.alarms,'compare',return_value=dict({str(i):'OK' for i in range(9)},other='ALARM')):
            with self.assertRaises(RuntimeError):
                gate.health(Mock())

    @patch.object(gate,'health')
    @patch.object(gate,'compute')
    @patch.object(gate.dashboard,'run')
    def test_changed_ledger(self,*args):
        with patch.object(gate.access.a,'snapshot',side_effect=[{'rev':5},{'rev':6}]):
            with self.assertRaisesRegex(RuntimeError,'Ledger changed'):
                gate.audit(Mock())
