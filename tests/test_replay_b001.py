import builtins
import hashlib
import io
import json
import unittest
from unittest.mock import MagicMock, patch
from redshift import replay_b001 as p

r = p.r


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.session = MagicMock(region_name=r.REGION)
        self.c = c = self.session.client.return_value
        self.mock(p,"queue_client",MagicMock(return_value=c))
        c.get_caller_identity.return_value={'Account':r.ACCOUNT}
        c.get_queue_url.return_value={'QueueUrl':'url'}
        self.arn=f'arn:aws:sqs:{r.REGION}:{r.ACCOUNT}:{p.QUEUE}'
        c.get_queue_attributes.return_value={'Attributes':{'QueueArn':self.arn}}
        self.event={'account':r.ACCOUNT,'region':r.REGION,'source':'aws.s3','detail-type':'Object Created',
                    'detail':{'bucket':{'name':p.BUCKET},'object':{'key':p.KEY,'version-id':'v1'}}}
        self.msg=dict(MessageId='id',ReceiptHandle='fresh',Attributes={'ApproximateReceiveCount':'1'})
        c.receive_message.return_value={'Messages':[self.msg]}
        self.data=b'{"batch_id":"B001","sequence_no":1}'
        c.get_object.return_value=dict(Body=io.BytesIO(self.data),ContentLength=len(self.data),VersionId='v1')
        self.mock(r.wh,'SHA',hashlib.sha256(self.data).hexdigest())
        self.mock(r.wh.db,'connection',MagicMock())
        self.audit=self.mock(r.wh,'audit',MagicMock(return_value=True))
        self.controls=self.mock(p,'controls',MagicMock(return_value={'rev':1}))
        self.mock(builtins,'print',MagicMock())

    def mock(self,obj,name,value):
        patcher=patch.object(obj,name,value)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def execute(self,action='ack',token=None):
        self.msg['Body']=json.dumps(self.event)
        digest=hashlib.sha256((self.arn+'\nid\n'+self.msg['Body']).encode()).hexdigest()
        p.run(self.session,action,token or digest)

    def blocked(self,token=None):
        with self.assertRaises(RuntimeError):
            self.execute(token=token)
        self.c.delete_message.assert_not_called()

    def test_preview(self):
        self.execute('preview')
        self.c.delete_message.assert_not_called()
        self.c.get_object.assert_called_once_with(Bucket=p.BUCKET,Key=p.KEY,VersionId='v1')

    def test_ack(self):
        self.execute()
        self.c.delete_message.assert_called_once_with(QueueUrl='url',ReceiptHandle='fresh')

    def test_changed_message(self):
        self.blocked('a'*64)

    def test_other_batch(self):
        self.event['detail']['object']['key']='B002/manifest.json'
        self.blocked()

    def test_missing_version(self):
        del self.event['detail']['object']['version-id']
        self.blocked()

    def test_changed_hash(self):
        self.c.get_object.return_value['Body']=io.BytesIO(b'x'*len(self.data))
        self.blocked()

    def test_wrong_origin(self):
        self.event['account']='other'
        self.blocked()

    def test_changed_ledger(self):
        self.controls.side_effect=[{'rev':1},{'rev':2}]
        self.blocked()

    def test_missing_audit(self):
        self.audit.return_value=False
        self.blocked()
        self.c.receive_message.assert_not_called()

    def test_empty_queue(self):
        self.c.receive_message.return_value={}
        self.execute()
        self.c.delete_message.assert_not_called()

    def test_expired(self):
        with patch.object(p.time,'monotonic',side_effect=[0,51]):
            self.blocked()
