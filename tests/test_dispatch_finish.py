import json
import unittest
from unittest.mock import Mock,patch
from infrastructure import finish_probe as p
from lambdas import dispatch_finish as f


class FinishTests(unittest.TestCase):
    def setUp(self):
        self.load('B004')

    def load(self,b):
        self.b=b
        self.row,self.slot,self.found,self.approved,self.blob=p.fixture(b,'a'*32)
        self.sqs=Mock()

    def finish(self):
        return f.outcome(self.row,self.slot,self.found,self.approved,p.WORKFLOW,p.ACCOUNT)

    def ack(self,row,version='probe-version'):
        return f.acknowledge_terminal(self.sqs,'url','handle',row,self.approved,self.b,version,self.blob)

    def test_commit(self):
        after=self.finish()
        self.assertEqual((after['committed'],after['rev']),(4,5))
        self.assertEqual(after['batches'][self.b]['state'],'COMMITTED')
        self.assertEqual(self.row['batches'][self.b]['state'],'IN_PROGRESS')

    def test_quarantine(self):
        self.load('B005')
        after=self.finish()
        self.assertEqual((after['committed'],after['rev']),(4,6))
        self.assertEqual(after['batches'][self.b]['state'],'QUARANTINED')
        self.assertTrue(self.ack(after))

    def test_replay_cannot_finalize(self):
        data=json.loads(self.found['output'])
        data['commitIntent']='verify'
        self.found['output']=json.dumps(data)
        with self.assertRaises(ValueError):
            self.finish()

    def test_owner(self):
        self.slot['owner']='other'
        with self.assertRaises(ValueError):
            self.finish()

    def test_execution(self):
        for key in ('status','name','input','executionArn','stateMachineArn'):
            with patch.dict(self.found,{key:'wrong'}),self.assertRaises(ValueError):
                self.finish()

    def test_evidence(self):
        for section,key in [('commitResult','Status'),('stageQuery','id'),('validation','manifest_version'),
                            ('warehouse','intent'),('quality','report_key'),('stagePlan','sha')]:
            data=json.loads(self.found['output'])
            data[section][key]='wrong'
            with patch.dict(self.found,{'output':json.dumps(data)}),self.assertRaises(ValueError):
                self.finish()

    def test_quarantine_no_warehouse(self):
        self.load('B005')
        self.found['output']=json.dumps(dict(json.loads(self.found['output']),warehouse={}))
        with self.assertRaises(ValueError):
            self.finish()

    def test_no_early_delete(self):
        self.assertFalse(self.ack(self.row))
        self.assertFalse(self.ack(self.finish(),'different'))
        self.sqs.delete_message.assert_not_called()
        self.assertTrue(self.ack(self.finish()))
        self.sqs.delete_message.assert_called_once_with(QueueUrl='url',ReceiptHandle='handle')

    def test_isolation(self):
        for key in (self.row['pk'],self.slot['pk']):
            self.assertTrue(key.startswith('PROBE#FINISH#'))
        session=Mock()
        with patch('builtins.print'):
            p.run('preview',session)
        session.client.assert_not_called()

    def test_transaction(self):
        def enc(value):
            return {'M':value} if isinstance(value,dict) else {'S':str(value)}
        def request():
            return f.finish_request(p.TABLE,self.row,self.slot,self.finish(),enc)
        tx=request()
        self.assertEqual(tx,request())
        self.assertEqual(len(tx['ClientRequestToken']),36)
        put,delete=tx['TransactItems']
        self.assertEqual(put['Put']['Item']['pk'],self.row['pk'])
        self.assertIn('rev',put['Put']['ExpressionAttributeNames'].values())
        self.assertIn('owner',delete['Delete']['ExpressionAttributeNames'].values())
        self.assertEqual(delete['Delete']['Key']['pk']['S'],self.slot['pk'])
