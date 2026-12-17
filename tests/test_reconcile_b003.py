import builtins
import json
import unittest
from unittest.mock import patch, MagicMock
from redshift import reconcile_b003 as p


class ReconcileB003Tests(unittest.TestCase):
    def mock(self,obj,key,**kw):
        stub=patch.object(obj,key,**kw)
        self.addCleanup(stub.stop)
        return stub.start()

    def setUp(self):
        self.session=MagicMock(region_name=p.r.REGION)
        self.client=self.session.client.return_value
        self.client.get_caller_identity.return_value={'Account':p.r.ACCOUNT}
        self.before=p.r.seed()
        self.before.update(rev=2,committed=2)
        self.before['batches']['B002']=dict(sha256=p.r.APPROVED['B002'],state='COMMITTED',owner='test')
        self.after=json.loads(json.dumps(self.before))
        self.after.update(rev=3,committed=3)
        self.after['batches']['B003']=dict(sha256=p.wh.SHA,state='COMMITTED',owner='test')
        self.controls=self.mock(p,'controls',return_value=self.before)
        self.write=self.mock(p,'advance')
        self.mock(p.wh.base.db,'connection')
        self.verify=self.mock(p.wh,'run')
        self.handle=self.mock(p,'handle_queue')
        self.output=self.mock(builtins,'print')

    def test_preview(self):
        p.run(self.session,'preview')
        self.assertEqual(self.verify.call_args.args[0],'verify')
        self.write.assert_not_called()
        self.handle.assert_not_called()

    def test_update(self):
        self.controls.side_effect=[self.before,self.before,self.after]
        p.run(self.session,'apply')
        self.write.assert_called_once_with(self.client,self.before)
        self.handle.assert_not_called()

    def test_repeat(self):
        self.controls.return_value=self.after
        p.run(self.session,'apply')
        self.write.assert_not_called()
        self.output.assert_called_with('RECONCILE_B003_OK')

    def test_conflict(self):
        self.after['batches']['B003']['sha256']='0'*64
        with self.assertRaises(RuntimeError):
            p.reconciled(self.after)

    def test_prior_digest(self):
        self.before['batches']['B002']['sha256']='0'*64
        with self.assertRaises(RuntimeError):
            p.run(self.session,'apply')
        self.write.assert_not_called()

    def test_missing_batch(self):
        with self.assertRaises(RuntimeError):
            p.reconciled(p.r.seed())

    def test_missing_token(self):
        with self.assertRaises(RuntimeError):
            p.run(self.session,'ack')
        self.handle.assert_not_called()

    def test_wait(self):
        with self.assertRaises(RuntimeError):
            p.run(self.session,'inspect')
        self.handle.assert_not_called()

    def test_audit_failure(self):
        self.verify.side_effect=RuntimeError('Not committed')
        with self.assertRaises(RuntimeError):
            p.run(self.session,'apply')
        self.write.assert_not_called()

    def test_race(self):
        self.controls.side_effect=[self.before,self.after]
        with self.assertRaises(RuntimeError):
            p.run(self.session,'apply')
        self.write.assert_not_called()

    def test_inspect_cannot_ack(self):
        with self.assertRaises(RuntimeError):
            p.run(self.session,'inspect','a'*64)
        self.handle.assert_not_called()


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.sqs=MagicMock()
        self.arn=f'arn:aws:sqs:{p.r.REGION}:{p.r.ACCOUNT}:{p.queue.QUEUE}'
        self.sqs.get_queue_url.return_value={'QueueUrl':'url'}
        self.sqs.get_queue_attributes.return_value={'Attributes':{'QueueArn':self.arn}}
        self.msg=dict(MessageId='id',Body='body',ReceiptHandle='fresh',Attributes={'ApproximateReceiveCount':'2'})
        self.sqs.receive_message.return_value={'Messages':[self.msg]}

    def execute(self,token):
        with patch.object(p,'manifest_version',return_value='v'), patch.object(p,'controls',return_value={}), \
             patch.object(p.queue,'queue_client',return_value=self.sqs), patch.object(p,'verify_event'), patch('builtins.print'):
            p.handle_queue(MagicMock(),{},token)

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
               'detail':{'bucket':{'name':p.etl.RAW},'object':{'key':'B003/manifest.json','version-id':'other'}}}
        with self.assertRaisesRegex(RuntimeError,'Different bucket'):
            p.verify_event({'Body':json.dumps(event)},'v',None)
