import io
import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import dispatcher_sandbox as s


class SandboxTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.api = self.session.client.return_value
        self.url = f'https://sqs.{s.r.REGION}.amazonaws.com/{s.r.ACCOUNT}/{s.STACK}'
        self.doc = s.template()
        self.resources = self.doc['Resources']
        self.fn = self.resources['Consumer']['Properties']
        self.env = dict(self.fn['Environment']['Variables'],TABLE=s.STACK,QUEUE_URL=self.url)
        self.api.describe_stacks.return_value = dict(Stacks=[dict(StackStatus='CREATE_COMPLETE',StackId='id')])
        self.api.get_template.return_value = dict(TemplateBody=self.doc)
        self.api.list_stack_resources.return_value = dict(StackResourceSummaries=[
            dict(LogicalResourceId=k,PhysicalResourceId=v) for k,v in
            dict(Consumer=s.STACK,Ledger=s.STACK,Queue=self.url,Role='test').items()])
        self.api.get_function_configuration.return_value = dict(State='Active',
            Role=f'arn:aws:iam::{s.r.ACCOUNT}:role/test',Environment=dict(Variables=self.env))
        self.row = dict(pk=s.r.KEY,batches={b:dict(manifest_version='v') for b in s.BATCHES})
        out = patch('builtins.print')
        out.start()
        self.addCleanup(out.stop)

    def test_artifact(self):
        self.assertEqual(self.doc,json.loads(s.PATH.read_bytes()))
        self.assertLessEqual(s.PATH.stat().st_size,51200)
        self.assertEqual(set(self.resources),{'Consumer','Queue','Role','Logs','Ledger'})
        self.assertEqual(self.fn['Code'],s.dispatcher_finish.local()['Resources']['Dispatcher']['Properties']['Code'])

    def test_permissions(self):
        policy = self.resources['Role']['Properties']['Policies'][0]['PolicyDocument']['Statement']
        self.assertEqual({a for g in policy for a in g['Action']},
            {'s3:GetObjectVersion','logs:CreateLogStream','logs:PutLogEvents','sqs:ReceiveMessage',
             'sqs:DeleteMessage','dynamodb:GetItem','dynamodb:PutItem','dynamodb:DeleteItem'})
        for g in policy:
            action = g['Action'][0]
            if action.startswith(('dynamodb:', 'sqs:')):
                target = 'Queue' if action.startswith('sqs:') else 'Ledger'
                self.assertEqual(g['Resource'],{'Fn::GetAtt':[target,'Arn']})
            if 'dynamodb:PutItem' in g['Action']:
                self.assertEqual(g['Condition']['ForAllValues:StringEquals']['dynamodb:LeadingKeys'],[s.r.SLOT])
        self.assertNotIn('ws-retail-manifests', json.dumps(policy))

    def test_preview(self):
        with patch.object(s.sqs_replay_probe,'snapshot',return_value=self.row):
            s.run(self.session,'preview')
        self.session.resource.assert_not_called()
        self.api.invoke.assert_not_called()

    def test_wrong_table(self):
        self.env['TABLE'] = s.r.TABLE
        self.assertRaises(RuntimeError,s.probe,self.session,self.row)
        self.session.resource.assert_not_called()

    def test_wrong_queue(self):
        self.api.list_stack_resources.return_value['StackResourceSummaries'][2]['PhysicalResourceId']='main'
        self.assertRaises(RuntimeError,s.probe,self.session,self.row)
        self.api.send_message.assert_not_called()

    def test_template_drift(self):
        self.fn['Timeout']=55
        self.assertRaises(RuntimeError,s.deployed,self.session)

    def test_success(self):
        db = self.session.resource.return_value.Table.return_value
        db.get_item.side_effect=lambda Key,ConsistentRead: dict(Item=self.row) if Key['pk']==s.r.KEY else {}
        states = [dict(state='EMPTY'),dict(state='ACKED',batch_id='B004',decision='REPLAY'),
                  dict(state='ACKED',batch_id='B005',decision='QUARANTINED'),dict(state='EMPTY')]
        self.api.invoke.side_effect = [dict(StatusCode=200,Payload=io.BytesIO(json.dumps(v).encode())) for v in states]
        with patch.object(s.sqs_replay_probe,'snapshot',return_value=self.row):
            s.probe(self.session,self.row)
        self.assertEqual(self.api.send_message.call_count,2)
        for c in self.api.send_message.call_args_list:
            self.assertEqual(c.kwargs['QueueUrl'],self.url)
        db.put_item.assert_not_called()

    def test_reject_wrong_decision(self):
        with patch.object(s,'tick',return_value=dict(state='ACKED',batch_id='B005',decision='REPLAY')):
            self.assertRaises(RuntimeError,s.exercise,self.api,self.api,self.url,self.row,'B005')

    def test_lock_present(self):
        self.session.resource.return_value.Table.return_value.get_item.return_value={'Item':{'pk':s.r.SLOT}}
        self.assertRaises(RuntimeError,s.probe,self.session,self.row)
        self.api.invoke.assert_not_called()
