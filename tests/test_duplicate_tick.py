import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import duplicate_tick as d


class DuplicateTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(batches={k:dict(manifest_version='version-'+k) for k in d.ROUTES})
        self.sqs = Mock()
        self.sqs.send_message.side_effect = [dict(MessageId=str(i)) for i in range(4)]
        self.db = Mock()
        self.session = Mock()
        for name in ('check','counts','tick','switch','deployed','rollback'):
            p = patch.object(d.box,name)
            setattr(self,name,p.start())
            self.addCleanup(p.stop)
        self.deployed.return_value = 'sid'

    def exercise(self):
        d.exercise(self.session,'sid',self.db,self.sqs,self.row)

    def test_pairs(self):
        self.exercise()
        calls = self.sqs.send_message.call_args_list
        self.assertEqual(len(calls),4)
        for i,batch in [(0,'B004'),(2,'B005')]:
            self.assertEqual(calls[i],calls[i+1])
            self.assertEqual(calls[i].kwargs['QueueUrl'],d.box.URL)
            obj = json.loads(calls[i].kwargs['MessageBody'])['detail']['object']
            self.assertEqual(obj,{'key':batch+'/manifest.json','version-id':'version-'+batch})
        self.assertEqual([c.args[1] for c in self.tick.call_args_list],
            [dict(state='ACKED',batch_id='B004',decision='REPLAY')]*2+
            [dict(state='ACKED',batch_id='B005',decision='QUARANTINED')]*2+
            [dict(state='EMPTY'),dict(state='PAUSED')])
        self.rollback.assert_called_once_with(self.session,'sid')
        d.check_proof(self.db.put_item.call_args.kwargs['Item'],'sid')

    def test_bad_version(self):
        self.row['batches']['B004']['manifest_version']='null'
        with self.assertRaises(RuntimeError):
            self.exercise()
        self.rollback.assert_called_once()
        self.sqs.send_message.assert_not_called()

    def test_stale_proof(self):
        with self.assertRaises(RuntimeError):
            d.check_proof(dict(stack_id='old',routes=d.ROUTES,message_ids=list('1234')),'sid')

    def test_duplicate_id(self):
        self.sqs.send_message.side_effect=[dict(MessageId='same')]*2
        with self.assertRaises(RuntimeError):
            self.exercise()
        self.rollback.assert_called_once()
        self.assertEqual(self.db.put_item.call_count,1)

    def test_failed_ack(self):
        self.tick.side_effect=RuntimeError('ack failed')
        with self.assertRaisesRegex(RuntimeError,'ack failed'):
            self.exercise()
        self.rollback.assert_called_once()
        self.assertEqual(self.sqs.send_message.call_count,1)

    def test_changed_ledger(self):
        self.check.side_effect=[None,None,RuntimeError('changed')]
        with self.assertRaisesRegex(RuntimeError,'changed'):
            self.exercise()
        self.rollback.assert_called_once()
        self.assertEqual(self.sqs.send_message.call_count,1)

    def test_failed_restore(self):
        self.rollback.side_effect=RuntimeError('restore')
        with self.assertRaisesRegex(RuntimeError,'restore'):
            self.exercise()
        self.assertEqual(self.db.put_item.call_count,1)

    @patch.object(d.gate,'audit')
    @patch.object(d.gate.access.a,'snapshot')
    def test_preview(self,*args):
        db=self.session.resource.return_value.Table.return_value
        db.get_item.side_effect=[dict(Item=dict(pk=d.empty_tick.KEY,stack_id='sid',
                                                 states=d.empty_tick.SEQUENCE)),{}]
        d.run('preview',self.session)
        self.switch.assert_not_called()
        self.tick.assert_not_called()
        db.put_item.assert_not_called()

    @patch.object(d.gate,'audit')
    @patch.object(d.gate.access.a,'snapshot')
    def test_verify(self,*args):
        db=self.session.resource.return_value.Table.return_value
        db.get_item.side_effect=[dict(Item=dict(pk=d.empty_tick.KEY,stack_id='sid',
            states=d.empty_tick.SEQUENCE)),dict(Item=dict(stack_id='sid',routes=d.ROUTES,
                                                         message_ids=list('1234')))]
        d.run('verify',self.session)
        self.switch.assert_not_called()
        self.tick.assert_not_called()
        db.put_item.assert_not_called()
