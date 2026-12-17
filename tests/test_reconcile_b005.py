import json
import unittest
from unittest.mock import MagicMock, patch
from redshift import reconcile_b005 as p


class LedgerTests(unittest.TestCase):
    def stub(self,obj,key,**kw):
        stub=patch.object(obj,key,**kw)
        self.addCleanup(stub.stop)
        return stub.start()

    def setUp(self):
        self.session=MagicMock(region_name=p.r.REGION)
        self.db=self.session.client.return_value
        self.db.get_caller_identity.return_value={'Account':p.r.ACCOUNT}
        self.row=p.r.seed()
        self.row.update(committed=4,rev=4)
        for b in ('B002','B003','B004'):
            self.row['batches'][b]=dict(state='COMMITTED',sha256=p.r.APPROVED[b])
        self.entry=dict(state='QUARANTINED',sha256=p.etl.SHA,manifest_version='v',run='id')
        self.after=dict(self.row,rev=5,batches=dict(self.row['batches'],B005=self.entry))
        self.controls=self.stub(p,'controls',return_value=self.row)
        self.write=self.stub(p,'advance')
        self.storage=self.stub(p,'verify_storage')
        self.proof=self.stub(p,'evidence',return_value=self.entry)
        self.handle=self.stub(p,'handle_queue')
        self.stub(p.wh.base.db,'connection')
        self.stub(p,'print',create=True)

    def test_preview(self):
        p.run(self.session,'preview')
        self.storage.assert_called_once()
        self.write.assert_not_called()
        self.handle.assert_not_called()

    def test_apply(self):
        self.controls.side_effect=[self.row,self.row,self.after]
        p.run(self.session,'apply')
        self.write.assert_called_once_with(self.db,self.row,self.entry)
        self.handle.assert_not_called()

    def test_no_increment(self):
        self.controls.side_effect=[self.row,self.row,dict(self.after,committed=5)]
        with self.assertRaises(RuntimeError):
            p.run(self.session,'apply')

    def test_repeat(self):
        self.controls.return_value=self.after
        for action in ('apply','verify'):
            p.run(self.session,action)
        self.write.assert_not_called()

    def test_conflicting_run(self):
        with self.assertRaises(RuntimeError):
            p.reconciled(self.after,dict(self.entry,run='other'))

    def test_bad_prior(self):
        self.row['batches']['B004']['sha256']='0'*64
        with self.assertRaises(RuntimeError):
            p.run(self.session,'apply')
        self.write.assert_not_called()

    def test_race(self):
        self.controls.side_effect=[self.row,self.after]
        with self.assertRaises(RuntimeError):
            p.run(self.session,'apply')
        self.write.assert_not_called()

    def test_no_early_receive(self):
        with self.assertRaises(RuntimeError):
            p.run(self.session,'inspect')
        self.handle.assert_not_called()

    def test_missing_token(self):
        with self.assertRaises(RuntimeError):
            p.run(self.session,'ack')
        self.handle.assert_not_called()

    def test_bad_storage(self):
        self.storage.side_effect=RuntimeError('Unexpected rows')
        with self.assertRaises(RuntimeError):
            p.run(self.session,'apply')
        self.write.assert_not_called()

    def test_bad_evidence(self):
        self.proof.side_effect=RuntimeError('Unexpected quality')
        with self.assertRaises(RuntimeError):
            p.run(self.session,'apply')
        self.write.assert_not_called()


class StorageTests(unittest.TestCase):
    @patch.object(p.wh,'run')
    @patch.object(p.wh.base,'query')
    def test_b005_in_staging(self,query,verify):
        expected=p.wh.stage.metrics(True)[0]
        rows=[[dict(stringValue=t),dict(longValue=expected['total_'+t]),dict(longValue=0)]
              for t in p.wh.base.SRC]
        query.return_value=rows
        with patch('builtins.print'):
            p.verify_storage(None,{})
        rows[0][2]['longValue']=1
        with self.assertRaises(RuntimeError):
            p.verify_storage(None,{})


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.sqs=MagicMock()
        self.arn=f'arn:aws:sqs:{p.r.REGION}:{p.r.ACCOUNT}:{p.queue.QUEUE}'
        self.sqs.get_queue_url.return_value={'QueueUrl':'url'}
        self.sqs.get_queue_attributes.return_value={'Attributes':{'QueueArn':self.arn}}
        self.msg=dict(MessageId='id',Body='body',ReceiptHandle='fresh',Attributes={'ApproximateReceiveCount':'2'})
        self.sqs.receive_message.return_value={'Messages':[self.msg]}

    def execute(self,token):
        row={'batches':{'B005':{'manifest_version':'v'}}}
        with patch.object(p,'controls',return_value=row), \
             patch.object(p.queue,'queue_client',return_value=self.sqs), patch.object(p,'verify_event'), patch('builtins.print'):
            p.handle_queue(MagicMock(),row,token)

    def test_inspect(self):
        self.execute(None)
        self.sqs.delete_message.assert_not_called()

    def test_ack(self):
        self.execute(p.fingerprint(self.arn,self.msg))
        self.sqs.delete_message.assert_called_once_with(QueueUrl='url',ReceiptHandle='fresh')

    def test_different_message(self):
        with self.assertRaises(RuntimeError):
            self.execute('0'*64)
        self.sqs.delete_message.assert_not_called()

    def test_version_mismatch(self):
        event={'source':'aws.s3','detail-type':'Object Created','region':p.r.REGION,'account':p.r.ACCOUNT,
               'detail':{'bucket':{'name':p.etl.RAW},'object':{'key':'B005/manifest.json','version-id':'other'}}}
        with self.assertRaisesRegex(RuntimeError,'Different bucket'):
            p.verify_event({'Body':json.dumps(event)},'v',None)
