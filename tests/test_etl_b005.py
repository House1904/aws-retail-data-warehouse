import io
import json
import unittest
from unittest.mock import MagicMock, patch
from redshift import etl_b005 as e


@patch('builtins.print')
class QuarantineTests(unittest.TestCase):
    def setUp(self):
        self.session=MagicMock(region_name=e.r.REGION)
        self.c=self.session.client.return_value
        self.c.get_caller_identity.return_value={'Account':e.r.ACCOUNT}
        self.run_id='aabbccdd-1234-1234-abcd-0123456789ab'
        self.key='reports/B005/'+self.run_id+'.json'
        self.report=dict(batch_id='B005',run=self.run_id,manifest_version='v',sha256=e.SHA,
                         state='QUARANTINED',rows=7,files=[],errors=json.loads(json.dumps(e.ERRORS)))
        self.q=dict(batch_id='B005',run=self.run_id,report_bucket=e.QUARANTINE,report_key=self.key,
                    state='QUARANTINED',rows=7,error_count=5,file_count=0)
        self.v=dict(batch_id='B005',manifest_version='v',manifest_sha256=e.SHA,profile='incremental',
                    file_count=5,source_rows=7,state='VALIDATED')
        self.c.list_objects_v2.side_effect=lambda Bucket,Prefix,MaxKeys: (
            {'Contents':[{'Key':self.key}]} if Bucket==e.QUARANTINE else {})

    def status(self):
        out=dict(validation=self.v,quality=self.q,etl=dict(run=self.run_id))
        self.c.describe_execution.return_value=dict(stateMachineArn=e.ARN,executionArn=e.EXEC,
            status='SUCCEEDED',input=json.dumps(e.payload('v')),output=json.dumps(out))
        data=json.dumps(self.report).encode()
        self.c.get_object.return_value=dict(Body=io.BytesIO(data),ContentLength=len(data))
        return e.run(self.session,'status')

    def test_quarantine(self,_):
        self.assertEqual(self.status(),self.report)
        self.c.start_execution.assert_not_called()
        self.c.receive_message.assert_not_called()

    def test_same_count_wrong_reason(self,_):
        self.report['errors'][0][2]='unexpected'
        with self.assertRaises(RuntimeError):
            self.status()

    def test_wrong_version(self,_):
        self.report['manifest_version']='other'
        with self.assertRaises(RuntimeError):
            self.status()

    def test_wrong_zone(self,_):
        self.q['report_bucket']=e.VALID
        with self.assertRaises(RuntimeError):
            self.status()

    def test_unexpected_success(self,_):
        self.q['state']='VALIDATED'
        with self.assertRaises(RuntimeError):
            self.status()

    def test_parquet(self,_):
        self.c.list_objects_v2.side_effect=[{}, {'Contents':[{'Key':self.key}]}, {'Contents':[{'Key':'part'}]}]
        with self.assertRaisesRegex(RuntimeError,'validated output'):
            self.status()

    def test_existing_report(self,_):
        with self.assertRaises(RuntimeError):
            e.run(self.session,'start')
        self.c.start_execution.assert_not_called()

    def test_requires_four(self,_):
        row=e.r.seed()
        for n in (2,3,4):
            key=f'B00{n}'
            row.update(rev=n,committed=n)
            row['batches'][key]=dict(state='COMMITTED',sha256=e.r.APPROVED[key])
            if n==3:
                with self.assertRaises(RuntimeError):
                    e.check_ledger(row)
        e.check_ledger(row)

    def test_start(self,_):
        with patch.object(e,'preview',return_value=e.payload('v')):
            e.run(self.session,'start')
        args=self.c.start_execution.call_args.kwargs
        self.assertEqual(json.loads(args['input'])['sequence_no'],5)
        self.assertEqual(args['name'],'ws-manual-B005-'+e.SHA)

    def test_no_positive_flow(self,_):
        with self.assertRaises(RuntimeError):
            e.Increment('B005',e.COUNTS)
