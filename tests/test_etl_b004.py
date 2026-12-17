import json
import unittest
from unittest.mock import MagicMock,patch
from redshift import etl_b004 as etl, etl_b003 as prior


def ledger():
    row=etl.r.seed()
    row.update(committed=3,rev=3)
    row["batches"]["B002"]=dict(state="COMMITTED",sha256=etl.r.APPROVED["B002"])
    row['batches']['B003']=dict(state='COMMITTED',sha256=prior.SHA)
    return row


@patch('builtins.print')
class TestB004(unittest.TestCase):
    def setUp(self):
        self.session=MagicMock(region_name=etl.r.REGION)
        self.c=self.session.client.return_value
        self.c.get_caller_identity.return_value={'Account':etl.r.ACCOUNT}

    def test_requires_b003(self,_):
        with self.assertRaises(RuntimeError):
            row=ledger()
            del row['batches']['B003']
            row.update(committed=2,rev=2)
            etl.check_ledger(row)

    def test_conflict(self,_):
        row=ledger()
        row['batches']['B003']['sha256']='0'*64
        with self.assertRaises(RuntimeError):
            etl.check_ledger(row)

    def test_ready(self,_):
        etl.check_ledger(ledger())
        self.assertEqual(etl.COUNTS,dict(customer=1,employee=1,product=1))

    def test_preview_no_start(self,_):
        with patch.object(etl,'preview',return_value=etl.payload('v')):
            etl.run(self.session,'preview')
        self.c.start_execution.assert_not_called()

    def test_start(self,_):
        with patch.object(etl,'preview',return_value=etl.payload('v')):
            etl.run(self.session,'start')
        args=self.c.start_execution.call_args.kwargs
        event=json.loads(args['input'])
        self.assertEqual((event['batch_id'],event['sequence_no'],event['key']),('B004',4,'B004/manifest.json'))
        self.assertEqual(args['name'],'ws-manual-B004-'+etl.SHA)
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

    def test_existing_report_blocks_start(self,_):
        manifest=dict(batch_id='B004',sequence_no=4,
                      files=[dict(key='B004/'+k+'.csv',rows=1,bytes=1,sha256=etl.SHA)
                             for k in etl.COUNTS])
        self.c.list_objects_v2.return_value={'Contents':[{'Key':'reports/B004/run.json'}]}
        with patch.object(etl.r,'paused'), patch.object(etl.r,'read',side_effect=[None,ledger()]), \
             patch('redshift.incremental_etl.fetch',side_effect=[
                 (b'{"batch_id":"B001","sequence_no":1,"files":[]}', 'v1'),
                 (json.dumps(manifest).encode(),'v4')]+[(b'x','v')]*3), \
             patch('redshift.incremental_etl.hashlib.sha256') as digest:
            digest.return_value.hexdigest.side_effect=[etl.r.APPROVED['B001']]+[etl.SHA]*4
            with self.assertRaisesRegex(RuntimeError,'report exists'):
                etl.run(self.session,'start')
        self.c.start_execution.assert_not_called()
