import hashlib
import json
import unittest
from unittest.mock import Mock, patch, call
from infrastructure import sqs_replay_probe as p


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.sqs = self.session.client.return_value
        name = p.PREFIX+'a'*32
        self.url = 'https://sqs.ap-southeast-1.amazonaws.com/'+p.r.ACCOUNT+'/'+name
        self.sqs.create_queue.return_value = {'QueueUrl':self.url}
        arn = 'arn:aws:sqs:'+p.r.REGION+':'+p.r.ACCOUNT+':'+name
        self.sqs.get_queue_attributes.return_value = {'Attributes':{'QueueArn':arn}}
        self.row = dict(pk=p.r.KEY, rev=5, committed=4, batches={})
        self.blobs = {}
        approved = {}
        for i,b in enumerate(p.pre.EXPECTED,1):
            blob = json.dumps(dict(batch_id=b, sequence_no=i)).encode()
            self.blobs[b] = blob
            approved[b] = hashlib.sha256(blob).hexdigest()
            self.row['batches'][b] = dict(state='COMMITTED' if i<5 else 'QUARANTINED',
                sha256=approved[b], manifest_version=p.backfill.PINNED.get(b,'v5'), error_count=5)
        for item in [patch('builtins.print'), patch.object(p.time,'sleep'),
                     patch.object(p,'uuid4',return_value=Mock(hex='a'*32)),
                     patch.dict(p.r.APPROVED, approved), patch.object(p.pre,'check'),
                     patch.object(p.pre,'controls',return_value=self.row),
                     patch.object(p,'fetch',side_effect=lambda s,b,k,n,v:(self.blobs[k[:4]],v))]:
            item.start()
            self.addCleanup(item.stop)
        self.responses = []
        self.sqs.send_message.side_effect = self.send
        self.sqs.receive_message.side_effect = lambda **kw:self.responses.pop(0) if self.responses else {}

    def send(self, QueueUrl, MessageBody):
        self.assertEqual(QueueUrl,self.url)
        batch = json.loads(MessageBody)['batch']
        for i in (1,2):
            msg = dict(MessageId=batch,Body=MessageBody,ReceiptHandle=batch+str(i),
                       Attributes={'ApproximateReceiveCount':str(i)})
            self.responses.append({'Messages':[msg]})
        return dict(MessageId=batch)

    def test_replay(self):
        p.run(self.session,'probe')
        self.assertEqual(self.sqs.delete_message.call_args_list,
            [call(QueueUrl=self.url,ReceiptHandle=b+'2') for b in ('B004','B005')])
        self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.url)

    def test_preview(self):
        p.run(self.session,'preview')
        self.sqs.create_queue.assert_not_called()

    def test_no_backfill(self):
        del self.row['batches']['B004']['manifest_version']
        self.assertRaises(RuntimeError,p.run,self.session,'probe')
        self.sqs.create_queue.assert_not_called()

    def test_wrong_url(self):
        self.sqs.create_queue.return_value['QueueUrl'] = self.url.split(p.PREFIX)[0]+'ws-retail-manifests'
        self.assertRaises(RuntimeError,p.run,self.session,'probe')
        self.sqs.delete_queue.assert_not_called()
        self.sqs.send_message.assert_not_called()

    def test_stale_handle(self):
        with patch.object(p,'receive',side_effect=[('same',1),('same',2)]):
            self.assertRaises(RuntimeError,p.run,self.session,'probe')
        self.sqs.delete_message.assert_not_called()
        self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.url)

    def test_ledger_change(self):
        p.pre.controls.side_effect = [self.row,dict(self.row,rev=6)]
        self.assertRaises(RuntimeError,p.run,self.session,'probe')
        self.sqs.delete_message.assert_not_called()
        self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.url)

    def test_timeout(self):
        self.sqs.receive_message.side_effect = lambda **kw:{}
        self.assertRaises(RuntimeError,p.run,self.session,'probe')
        self.sqs.delete_message.assert_not_called()
        self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.url)

    def test_other_message(self):
        self.responses.append({'Messages':[dict(MessageId='other')]})
        self.assertRaises(RuntimeError,p.run,self.session,'probe')
        self.sqs.delete_message.assert_not_called()
        self.sqs.delete_queue.assert_called_once_with(QueueUrl=self.url)
