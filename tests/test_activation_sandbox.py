import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import activation_sandbox as a


class ActivationTests(unittest.TestCase):
    def setUp(self):
        self.sid=a.PREFIX+'abc'
        self.session=Mock()
        self.cf=self.session.client.return_value
        self.cf.describe_stacks.return_value={'Stacks':[{'StackStatus':'UPDATE_COMPLETE'}]}
        self.row=dict(batches={b:dict(manifest_version='version') for b in ('B004','B005')})

    def test_template(self):
        doc=a.template()
        self.assertEqual(doc,json.loads(a.PATH.read_text(encoding='utf8')))
        self.assertEqual(doc['Parameters']['SandboxMode']['Default'],'PAUSED')
        res=doc['Resources']
        self.assertEqual(set(res),{'Role','Consumer','Queue','Ledger','Logs'})
        self.assertEqual(res['Consumer']['Properties']['Environment']['Variables']['MODE'],{'Ref':'SandboxMode'})
        self.assertEqual(res['Consumer']['Properties']['Code'],
                         a.access.generate()['Resources']['Dispatcher']['Properties']['Code'])
        for bad in ('states:','glue:','redshift','ws-retail-manifests','ws-retail-control'):
            self.assertNotIn(bad,json.dumps(res['Role']))

    def test_wrong_target(self):
        with self.assertRaises(RuntimeError):
            a.switch(self.cf,'ws-retail-dispatcher','LIVE')
        self.cf.update_stack.assert_not_called()

    def test_switch(self):
        a.switch(self.cf,self.sid,'PAUSED')
        self.cf.update_stack.assert_called_once_with(StackName=self.sid,UsePreviousTemplate=True,
            Capabilities=['CAPABILITY_IAM'],Parameters=[dict(ParameterKey='SandboxMode',ParameterValue='PAUSED')])

    def test_rollback(self):
        with patch.object(a,'stack',return_value=(self.sid,'LIVE')), patch.object(a,'switch') as switch, \
             patch.object(a,'deployed',return_value=self.sid):
            a.rollback(self.session,self.sid)
            switch.assert_called_once_with(self.cf,self.sid,'PAUSED')

    def test_already_paused(self):
        with patch.object(a,'stack',return_value=(self.sid,'PAUSED')), patch.object(a,'switch') as switch, \
             patch.object(a,'deployed',return_value=self.sid):
            a.rollback(self.session,self.sid)
            switch.assert_not_called()

    def test_replaced(self):
        with patch.object(a,'stack',return_value=(self.sid+'2','LIVE')), patch.object(a,'switch') as switch:
            with self.assertRaises(RuntimeError):
                a.rollback(self.session,self.sid)
            switch.assert_not_called()

    def exercise(self, bad_ack=False, wrong_message=False):
        db,sqs,client=Mock(),Mock(),Mock()
        sqs.send_message.return_value={'MessageId':'test'}
        sqs.receive_message.return_value={'Messages':[dict(MessageId='wrong' if wrong_message else 'test',
            Attributes={'ApproximateReceiveCount':'1'})]}
        with patch.object(a,'check'), patch.object(a,'counts'), patch.object(a,'switch'), \
             patch.object(a,'deployed',return_value=self.sid), patch.object(a,'rollback') as rollback, \
             patch.object(a,'tick',side_effect=[None,RuntimeError('ack') if bad_ack else None,None]):
            try:
                a.exercise(self.session,self.sid,db,sqs,client,self.row)
            finally:
                rollback.assert_called_once_with(self.session,self.sid)
                sqs.delete_message.assert_not_called()
                for call in sqs.send_message.call_args_list:
                    self.assertEqual(call.kwargs['QueueUrl'],a.URL)
        self.assertEqual(db.put_item.call_args.kwargs['Item']['retained'],'B005')

    def test_ack_error_restores(self):
        with self.assertRaisesRegex(RuntimeError,'ack'):
            self.exercise(bad_ack=True)

    def test_wrong_message(self):
        with self.assertRaisesRegex(RuntimeError,'retained'):
            self.exercise(wrong_message=True)

    def test_cycle(self):
        self.exercise()

    def test_no_main_live(self):
        with self.assertRaises(RuntimeError):
            a.run('live')
