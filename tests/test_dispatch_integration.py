import copy
import hashlib
import json
import unittest
from decimal import Decimal
from unittest.mock import Mock,patch
from infrastructure import dispatcher_finish as review, finish_probe as p


class IntegratedFinishTests(unittest.TestCase):
    def setUp(self):
        self.doc=review.local()
        self.ns={'__package__':''}
        exec(self.doc['Resources']['Dispatcher']['Properties']['Code']['ZipFile'],self.ns)
        self.table,self.queue,self.sf,self.db=Mock(),Mock(),Mock(),Mock()
        self.env=dict(ACCOUNT=p.ACCOUNT,WORKFLOW_ARN=p.WORKFLOW,RAW_BUCKET=p.pre.RAW,TABLE=p.TABLE,QUEUE_URL='url')
        self.load('B004')

    def load(self,batch):
        row,slot,found,approved,blob=p.fixture(batch,'a'*32)
        self.row=dict(row,pk='STATE#PIPELINE',rev=Decimal(row['rev']),committed=Decimal(row['committed']))
        self.slot=dict(slot,pk='LOCK#PIPELINE')
        self.found=found
        self.ns['APPROVED']=approved
        self.ns['manifest']=lambda *args:('probe-version',blob)
        self.ns['encode_field']=lambda v: {'M':json.loads(json.dumps(v,default=int))} if isinstance(v,dict) else {'S':str(v)}
        self.ns['reserve']=lambda *args:False
        self.sf.describe_execution.return_value=found
        self.table.get_item.side_effect=lambda Key,ConsistentRead:dict(Item=self.row if Key['pk']=='STATE#PIPELINE' else self.slot)
        self.batch=batch

    def tick(self):
        return self.ns['dispatch'](self.table,self.queue,self.sf,self.env,'consumer',12,None,self.db)

    def duplicate(self):
        self.row=p.outcome(self.row,self.slot,self.found,self.ns['APPROVED'],p.WORKFLOW,p.ACCOUNT)
        self.slot=dict(owner='consumer',phase='RESERVED')
        self.ns['reserve']=lambda *args:True
        event={'source':'aws.s3','detail-type':'Object Created','account':p.ACCOUNT,'region':p.pre.r.REGION,
               'detail':{'bucket':{'name':p.pre.RAW},'object':{'key':self.batch+'/manifest.json','version-id':'probe-version'}}}
        self.queue.receive_message.return_value={'Messages':[dict(Body=json.dumps(event),ReceiptHandle='fresh')]}

    def test_finish(self):
        for batch,result in [('B004','COMMITTED'),('B005','QUARANTINED')]:
            self.load(batch)
            reply=self.tick()
            self.assertEqual(reply['result'],result)
            self.assertEqual(reply['committed'],4)
            tx=self.db.transact_write_items.call_args.kwargs['TransactItems']
            self.assertEqual(tx[0]['Put']['Item']['pk'],'STATE#PIPELINE')
            self.assertEqual(tx[1]['Delete']['Key']['pk']['S'],'LOCK#PIPELINE')
            json.dumps(reply)
        self.queue.receive_message.assert_not_called()
        self.queue.delete_message.assert_not_called()

    def test_incomplete(self):
        for status in ('RUNNING','FAILED','TIMED_OUT','ABORTED','PENDING_REDRIVE'):
            self.found['status']=status
            self.assertEqual(self.tick()['state'],'IN_PROGRESS' if status=='RUNNING' else 'REVIEW')
        self.db.transact_write_items.assert_not_called()
        self.table.delete_item.assert_not_called()
        self.queue.receive_message.assert_not_called()

    def test_wrong_execution(self):
        self.slot['execution_arn']='wrong'
        with self.assertRaises(ValueError):
            self.tick()
        self.sf.describe_execution.assert_not_called()

    def test_verify_rejected(self):
        obj=json.loads(self.found['output'])
        obj['commitIntent']='verify'
        self.found['output']=json.dumps(obj)
        with self.assertRaises(ValueError):
            self.tick()
        self.db.transact_write_items.assert_not_called()
        self.queue.delete_message.assert_not_called()

    def test_uncertain_write(self):
        self.db.transact_write_items.side_effect=TimeoutError()
        with self.assertRaises(TimeoutError):
            self.tick()
        self.queue.delete_message.assert_not_called()
        self.table.delete_item.assert_not_called()

    def test_ack(self):
        for b in ('B004','B005'):
            self.load(b)
            self.duplicate()
            self.assertEqual(self.tick()['state'],'ACKED')
            self.queue.delete_message.assert_called_once_with(QueueUrl='url',ReceiptHandle='fresh')
            self.queue.reset_mock()
        self.sf.start_execution.assert_not_called()

    def test_no_legacy_ack(self):
        self.duplicate()
        del self.row['batches']['B004']['manifest_version']
        self.assertEqual(self.tick()['state'],'REVIEW')
        self.queue.delete_message.assert_not_called()

    def test_lock_lost(self):
        self.duplicate()
        self.slot['owner']='other'
        self.table.delete_item.side_effect=AssertionError('Lost lock')
        self.assertEqual(self.tick()['state'],'CHECK_PENDING')
        self.queue.delete_message.assert_not_called()

    def test_compare(self):
        self.assertTrue(review.compare(self.doc,self.doc))
        old=copy.deepcopy(self.doc)
        old['Resources']['Dispatcher']['Properties']['Code']['ZipFile']='prior'
        with patch.object(review,'PRIOR',hashlib.sha256(b'prior').hexdigest()):
            self.assertFalse(review.compare(old,self.doc))
            old['Resources']['Schedule']['Properties']['State']='ENABLED'
            with self.assertRaises(RuntimeError):
                review.compare(old,self.doc)

    def test_offline(self):
        session=Mock()
        with patch('builtins.print'):
            review.run('plan',session)
        session.client.assert_not_called()
