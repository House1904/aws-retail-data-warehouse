import json
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
import hashlib

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from infrastructure.build_dispatcher import generate

DOC = json.loads((ROOT/'infrastructure/dispatcher.json').read_text())
RES = DOC['Resources']
CODE = RES['Dispatcher']['Properties']['Code']['ZipFile']
NS = {}
exec(CODE, NS)


class Busy(Exception):
    response = {'Error': {'Code': 'ConditionalCheckFailedException'}}


class DispatcherTests(unittest.TestCase):
    def setUp(self):
        self.table, self.queue, self.sf = Mock(), Mock(), Mock()
        self.event = {'account': '123', 'region': 'ap-southeast-1', 'source': 'aws.s3',
                      'detail-type': 'Object Created', 'detail': {'bucket': {'name': 'raw'},
                      'object': {'key': 'B001/manifest.json', 'version-id': 'v1'}}}
        self.env = dict(ACCOUNT='123', RAW_BUCKET='raw', QUEUE_URL='queue', TABLE='t', WORKFLOW_ARN='arn:aws:states:ap-southeast-1:123:stateMachine:demo')

    def tick(self):
        self.db=Mock()
        self.queue.receive_message.return_value = {'Messages': [
            {'Body': json.dumps(self.event), 'ReceiptHandle': 'receipt'}]}
        return NS['dispatch'](self.table, self.queue, self.sf, self.env, 'owner', 200, Mock(),self.db)

    def test_paused_template(self):
        self.assertEqual(DOC, generate())
        self.assertEqual(RES['Schedule']['Properties']['State'], 'DISABLED')
        self.assertNotIn('sqs:', json.dumps(RES['DispatcherRole']))
        env = RES['Dispatcher']['Properties']['Environment']['Variables']
        sdk = Mock()
        with patch.dict(sys.modules, boto3=sdk), patch.dict('os.environ', dict(MODE=env['MODE'], TABLE='t')):
            self.assertEqual(NS['handler']({'action':'tick'}, Mock())['state'], 'PAUSED')
            sdk.client.assert_not_called()

    def test_probe(self):
        self.table.put_item.side_effect = [None, Busy()]
        self.assertEqual(NS['probe'](self.table, 'test', 200)['state'], 'PROBE_OK')
        self.assertEqual(self.table.delete_item.call_args.kwargs['Key']['pk'], 'PROBE#LOCK')

    def test_busy_no_receive(self):
        self.table.put_item.side_effect = Busy()
        self.table.get_item.return_value={}
        self.assertEqual(self.tick()['state'], 'BUSY')
        self.queue.receive_message.assert_not_called()

    def test_invalid_no_ack(self):
        self.event['detail']['object']['key'] = 'B001/customer.csv'
        with self.assertRaises(ValueError):
            self.tick()
        self.sf.start_execution.assert_not_called()
        self.queue.delete_message.assert_not_called()
        self.table.delete_item.assert_called_once()

    @patch.dict(NS, ledger=lambda t: dict(pk='STATE#PIPELINE',batches={},committed=0,rev=1),
                APPROVED={'B001':hashlib.sha256(b'{"batch_id":"B001","sequence_no":1}').hexdigest()},
                manifest=lambda *a: ('v1',b'{"batch_id":"B001","sequence_no":1}'),
                request=lambda *a: dict(TransactItems=[]))
    def test_unconfirmed_no_ack(self):
        self.sf.start_execution.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            self.tick()
        self.queue.delete_message.assert_not_called()
        self.table.delete_item.assert_not_called()

    @patch.dict(NS, ledger=lambda t: dict(pk='STATE#PIPELINE',batches={},committed=0,rev=1),
                APPROVED={'B001':hashlib.sha256(b'{"batch_id":"B001","sequence_no":1}').hexdigest()},
                manifest=lambda *a: ('v1',b'{"batch_id":"B001","sequence_no":1}'),
                request=lambda *a: dict(TransactItems=[]))
    def test_handoff(self):
        arn=NS['execution_arn'](self.env['WORKFLOW_ARN'],'ws-B001-'+NS['APPROVED']['B001'])
        self.sf.start_execution.return_value = {'executionArn':arn}
        self.assertEqual(self.tick()['state'], 'STARTED')
        self.db.transact_write_items.assert_called_once()
        self.table.update_item.assert_called_once()
        args = self.sf.start_execution.call_args.kwargs
        self.assertEqual(json.loads(args['input'])['version_id'], 'v1')
        self.assertEqual(args['name'], 'ws-B001-' + NS['APPROVED']['B001'])
        self.queue.delete_message.assert_not_called()
        self.table.delete_item.assert_not_called()
