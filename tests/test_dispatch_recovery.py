import json
import unittest
from unittest.mock import MagicMock,patch
from infrastructure.build_dispatcher import generate
from infrastructure.claim_probe import fixture


class Failure(Exception):
    def __init__(self,code):
        self.response={'Error':{'Code':code}}


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.ns={'__package__':''}
        exec(generate()['Resources']['Dispatcher']['Properties']['Code']['ZipFile'],self.ns)
        self.row,self.slot,self.plan,_=fixture('owner')
        self.ns['APPROVED']['B005']=self.plan['entry']['sha256']
        self.env=dict(WORKFLOW_ARN='arn:aws:states:ap-southeast-1:123:stateMachine:demo',
                      RAW_BUCKET='probe-bucket',ACCOUNT='123',QUEUE_URL='q',TABLE='t')
        self.row.update(pk=self.ns['LEDGER'],rev=5)
        self.row['batches']['B005']=self.plan['entry']
        self.slot.update(pk=self.ns['SLOT'],phase='STARTING',since=100,workflow_arn=self.env['WORKFLOW_ARN'],
                         execution_name=self.plan['name'],payload_json=self.plan['payload'])
        self.table,self.sf,self.sqs=MagicMock(),MagicMock(),MagicMock()
        self.table.get_item.side_effect=lambda Key,ConsistentRead:dict(
            Item=self.slot if Key['pk']==self.ns['SLOT'] else self.row)
        self.arn=self.env['WORKFLOW_ARN'].replace(':stateMachine:',':execution:')+':'+self.plan['name']
        self.sf.describe_execution.return_value=dict(executionArn=self.arn,stateMachineArn=self.env['WORKFLOW_ARN'],
                                                      input=self.plan['payload'],status='RUNNING')
        self.sf.start_execution.return_value={'executionArn':self.arn}

    def tick(self,now=200):
        with patch.dict(self.ns,reserve=lambda *args:False):
            return self.ns['dispatch'](self.table,self.sqs,self.sf,self.env,'different',now,None)

    def tearDown(self):
        self.sqs.delete_message.assert_not_called()
        self.table.delete_item.assert_not_called()

    def test_recover(self):
        self.assertEqual(self.tick()['state'],'RECOVERED')
        self.sqs.receive_message.assert_not_called()
        self.sf.start_execution.assert_not_called()
        self.table.update_item.assert_called_once()

    def test_closed(self):
        self.sf.describe_execution.return_value['status']='FAILED'
        self.assertEqual(self.tick()['status'],'FAILED')
        self.sf.start_execution.assert_not_called()

    def test_different_input(self):
        self.sf.describe_execution.return_value['input']='{}'
        with self.assertRaises(ValueError):
            self.tick()
        self.table.update_item.assert_not_called()

    def test_different_owner(self):
        self.slot['owner']='another'
        with self.assertRaises(ValueError):
            self.tick()
        self.sf.describe_execution.assert_not_called()

    def test_missing(self):
        self.sf.describe_execution.side_effect=Failure('ExecutionDoesNotExist')
        self.assertEqual(self.tick()['state'],'STARTED')
        self.sf.start_execution.assert_called_once_with(stateMachineArn=self.env['WORKFLOW_ARN'],
            name=self.plan['name'],input=self.plan['payload'])

    def test_retry_window(self):
        self.sf.describe_execution.side_effect=Failure('ExecutionDoesNotExist')
        self.assertEqual(self.tick(101)['state'],'CHECK_PENDING')
        self.assertEqual(self.tick(1001)['state'],'REVIEW')
        self.sf.start_execution.assert_not_called()

    def test_access_denied(self):
        self.sf.describe_execution.side_effect=Failure('AccessDeniedException')
        with self.assertRaises(Failure):
            self.tick()
        self.sf.start_execution.assert_not_called()

    def test_collision(self):
        self.sf.describe_execution.side_effect=Failure('ExecutionDoesNotExist')
        self.sf.start_execution.side_effect=Failure('ExecutionAlreadyExists')
        self.assertEqual(self.tick()['state'],'CHECK_PENDING')
        self.table.update_item.assert_not_called()

    def test_transaction_timeout(self):
        del self.row['batches']['B005']
        self.row['rev']=4
        db=MagicMock()
        db.transact_write_items.side_effect=TimeoutError()
        event={'source':'aws.s3','detail-type':'Object Created','account':'123','region':'ap-southeast-1',
               'detail':{'bucket':{'name':'probe-bucket'},'object':{'key':'B005/manifest.json','version-id':'probe-version'}}}
        self.sqs.receive_message.return_value={'Messages':[{'Body':json.dumps(event)}]}
        with patch.dict(self.ns,request=lambda *a:{},manifest=lambda *a:('probe-version',b'{"batch_id":"B005","sequence_no":5}')):
            with self.assertRaises(TimeoutError):
                self.ns['dispatch'](self.table,self.sqs,self.sf,self.env,'owner',200,None,db)
        db.transact_write_items.assert_called_once()
        self.sf.start_execution.assert_not_called()
