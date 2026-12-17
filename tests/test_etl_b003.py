import json
import unittest
from unittest.mock import MagicMock,patch
from redshift import etl_b003 as etl, etl_b002 as prior


def ledger():
    row=etl.r.seed()
    row.update(committed=2,rev=2)
    row['batches']['B002']=dict(state='COMMITTED',sha256=prior.SHA)
    return row


@patch('builtins.print')
class TestB003(unittest.TestCase):
    def setUp(self):
        self.session=MagicMock(region_name=etl.r.REGION)
        self.c=self.session.client.return_value
        self.c.get_caller_identity.return_value={'Account':etl.r.ACCOUNT}

    def test_requires_b002(self,_):
        with self.assertRaises(RuntimeError):
            etl.check_ledger(etl.r.seed())

    def test_conflict(self,_):
        row=ledger()
        row['batches']['B002']['sha256']='0'*64
        with self.assertRaises(RuntimeError):
            etl.check_ledger(row)

    def test_ready(self,_):
        etl.check_ledger(ledger())
        self.assertEqual(sum(etl.COUNTS.values()),42248)

    def test_preview_no_start(self,_):
        with patch.object(etl,'preview',return_value=etl.payload('v')):
            etl.run(self.session,'preview')
        self.c.start_execution.assert_not_called()

    def test_start(self,_):
        with patch.object(etl,'preview',return_value=etl.payload('v')):
            etl.run(self.session,'start')
        args=self.c.start_execution.call_args.kwargs
        event=json.loads(args['input'])
        self.assertEqual((event['batch_id'],event['sequence_no'],event['key']),('B003',3,'B003/manifest.json'))
        self.assertEqual(args['name'],'ws-manual-B003-'+etl.SHA)
        self.assertLessEqual(len(args['name']),80)

    def test_status_no_start(self,_):
        self.c.describe_execution.return_value={'status':'RUNNING'}
        etl.run(self.session,'status')
        self.c.describe_execution.assert_called_once_with(executionArn=etl.EXEC)
        self.c.start_execution.assert_not_called()

    def test_wrong_execution(self,_):
        with self.assertRaises(RuntimeError):
            etl.verify(self.c,dict(stateMachineArn=etl.ARN,executionArn=prior.EXEC,status='SUCCEEDED'))

    def test_version(self,_):
        with self.assertRaises(RuntimeError):
            etl.payload('null')
