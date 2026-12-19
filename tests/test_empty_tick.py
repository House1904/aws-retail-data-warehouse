import unittest
from unittest.mock import Mock, patch
from infrastructure import empty_tick as e


class EmptyTick(unittest.TestCase):
    def test_plan(self):
        e.run('plan')

    def setUp(self):
        self.session = Mock()
        self.db = Mock()
        self.db.get_item.return_value = {}
        self.sqs = Mock()
        for name in ('counts','switch','deployed','tick','rollback'):
            p = patch.object(e.box,name)
            setattr(self,name,p.start())
            self.addCleanup(p.stop)
        self.deployed.return_value = 'id'

    def exercise(self):
        e.exercise(self.session,'id',self.db,self.sqs)

    def test_success(self):
        self.exercise()
        self.assertEqual([c.args[1]['state'] for c in self.tick.call_args_list],
                         ['PAUSED','EMPTY','EMPTY','PAUSED'])
        self.switch.assert_called_once_with(self.session.client.return_value,'id','LIVE')
        self.rollback.assert_called_once_with(self.session,'id')
        self.db.put_item.assert_called_once_with(Item=dict(pk=e.KEY,stack_id='id',states=e.SEQUENCE),
                                                 ConditionExpression='attribute_not_exists(pk)')
        self.sqs.send_message.assert_not_called()

    def test_lock(self):
        self.db.get_item.return_value={'Item':{'pk':'LOCK#PIPELINE'}}
        with self.assertRaises(RuntimeError):
            self.exercise()
        self.switch.assert_not_called()

    def test_prior(self):
        self.db.get_item.side_effect=lambda Key,**k: {'Item':{'pk':e.KEY}} if Key['pk']==e.KEY else {}
        with self.assertRaisesRegex(RuntimeError,'Existing proof'):
            self.exercise()
        self.tick.assert_not_called()

    def test_failed_live(self):
        self.tick.side_effect=[None,RuntimeError('failed')]
        with self.assertRaisesRegex(RuntimeError,'failed'):
            self.exercise()
        self.rollback.assert_called_once_with(self.session,'id')
        self.db.put_item.assert_not_called()

    def test_switch_timeout(self):
        self.switch.side_effect=TimeoutError()
        with self.assertRaises(TimeoutError):
            self.exercise()
        self.rollback.assert_called_once_with(self.session,'id')
        self.db.put_item.assert_not_called()

    @patch.object(e.gate,'audit')
    def test_preview(self,audit):
        e.run('preview',self.session)
        audit.assert_called_once_with(self.session)
        self.session.resource.assert_not_called()
        self.tick.assert_not_called()

    @patch.object(e.gate,'audit')
    @patch.object(e.gate.access.a,'snapshot',return_value={'rev':5})
    def test_verify(self,*args):
        self.session.resource.return_value.Table.return_value=self.db
        self.db.get_item.side_effect=lambda Key,**k: {'Item':dict(pk=e.KEY,stack_id='id',
            states=e.SEQUENCE)} if Key['pk']==e.KEY else {}
        e.run('verify',self.session)
        self.tick.assert_not_called()
        self.switch.assert_not_called()
        self.db.put_item.assert_not_called()
