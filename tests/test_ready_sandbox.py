import io
import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import ready_sandbox as s
from lambdas.dispatch_claim import prepare
from lambdas.dispatcher import parse
from lambdas import dispatcher


class ReadyTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(pk=s.r.KEY,rev=5,committed=4,batches={
            b:dict(sha256=h,state='QUARANTINED' if b=='B005' else 'COMMITTED',
                   manifest_version='version') for b,h in s.r.APPROVED.items()})
        self.session = Mock()
        self.api = self.session.client.return_value
        self.table = self.session.resource.return_value.Table.return_value
        self.wf = f'arn:aws:states:{s.r.REGION}:{s.r.ACCOUNT}:stateMachine:echo-test'
        self.arn = s.execution_arn(self.wf,s.NAME)
        self.url = f'https://sqs.{s.r.REGION}.amazonaws.com/{s.r.ACCOUNT}/{s.STACK}'
        self.api.describe_stacks.return_value = dict(Stacks=[dict(StackId='id',StackStatus='CREATE_COMPLETE')])
        self.api.get_template.return_value = dict(TemplateBody=s.template())
        ids = dict(Echo=self.wf,Queue=self.url,Ledger=s.STACK,Consumer=s.STACK,Role='role',EchoRole='echo')
        self.api.list_stack_resources.return_value = dict(StackResourceSummaries=[
            dict(LogicalResourceId=k,PhysicalResourceId=v) for k,v in ids.items()])
        prefix = f'arn:aws:iam::{s.r.ACCOUNT}:role/'
        self.api.describe_state_machine.return_value = dict(type='STANDARD',status='ACTIVE',
            roleArn=prefix+'echo',definition=json.dumps(s.ASL))
        self.api.get_function_configuration.return_value = dict(State='Active',Role=prefix+'role',
            Environment=dict(Variables=dict(MODE='LIVE',RAW_BUCKET=s.RAW,ACCOUNT=s.r.ACCOUNT,
                QUEUE_URL=self.url,TABLE=s.STACK,WORKFLOW_ARN=self.wf)))
        self.api.list_executions.return_value = dict(executions=[])
        self.api.invoke.return_value = dict(StatusCode=200,Payload=io.BytesIO(
            json.dumps(dict(state='STARTED',execution=self.arn)).encode()))
        blob = json.dumps(dict(batch_id='B004',sequence_no=4)).encode()
        self.ledger = s.seed(self.row)
        with patch('lambdas.dispatch_claim.classify',return_value='READY'):
            _,plan = prepare(self.ledger,s.r.SLOT,s.r.APPROVED,'B004','version',blob,s.RAW,'owner')
        self.ledger['rev'] += 1
        self.ledger['batches']['B004'] = plan['entry']
        self.slot = dict(pk=s.r.SLOT,owner='owner',phase='STARTED',execution_name=plan['name'],
                         execution_arn=self.arn,workflow_arn=self.wf,payload_json=plan['payload'])
        self.result = dict(status='SUCCEEDED',executionArn=self.arn,stateMachineArn=self.wf,
                           name=plan['name'],input=plan['payload'],output=plan['payload'])
        self.api.describe_execution.return_value = self.result
        for p in [patch('builtins.print'),patch.object(s.sqs_replay_probe,'snapshot',return_value=self.row)]:
            p.start()
            self.addCleanup(p.stop)

    def test_template_line_endings(self):
        data = (json.dumps(s.template(), indent=2)+'\n').encode()
        s.check_template(s.PATH.read_bytes(), data)
        s.check_template(data, data)
        s.check_template(data.replace(b'\n', b'\r\n'), data)

    def test_template_drift_and_size(self):
        self.assertRaises(RuntimeError, s.check_template, b'{"a":2}\r\n', b'{"a":1}\n')
        self.assertRaises(RuntimeError, s.check_template, b'\r\n'*25601, b'\n'*25601)

    def test_template(self):
        doc = s.template()
        self.assertEqual(doc,json.loads(s.PATH.read_bytes()))
        res = doc['Resources']
        self.assertEqual(set(res),{'Queue','Ledger','Role','Logs','Consumer','Echo','EchoRole'})
        self.assertEqual(res['Consumer']['Properties']['Code'],
                         s.base.template()['Resources']['Consumer']['Properties']['Code'])
        self.assertEqual(json.loads(res['Echo']['Properties']['DefinitionString']),
                         {'StartAt':'Echo','States':{'Echo':{'Type':'Pass','End':True}}})
        self.assertNotIn('Policies',res['EchoRole']['Properties'])

    def test_scope(self):
        rules = s.template()['Resources']['Role']['Properties']['Policies'][0]['PolicyDocument']['Statement']
        grants = {a:g['Resource'] for g in rules for a in g['Action']}
        self.assertEqual(grants['states:StartExecution'],{'Ref':'Echo'})
        self.assertEqual(grants['sqs:ReceiveMessage'],{'Fn::GetAtt':['Queue','Arn']})
        self.assertEqual(grants['dynamodb:UpdateItem'],{'Fn::GetAtt':['Ledger','Arn']})
        self.assertEqual(grants['s3:GetObjectVersion'],[f'arn:aws:s3:::{s.RAW}/B004/manifest.json'])
        self.assertNotIn('sqs:DeleteMessage',grants)
        self.assertNotIn('*',json.dumps(rules))

    def test_preview(self):
        s.run(self.session,'preview')
        self.session.client.assert_not_called()

    def test_probe(self):
        self.table.get_item.side_effect = [{},{},dict(Item=self.slot),dict(Item=self.ledger)]
        s.run(self.session,'probe')
        self.table.put_item.assert_called_once_with(Item=s.seed(self.row),ConditionExpression='attribute_not_exists(pk)')
        self.api.invoke.assert_called_once()
        kwargs = self.api.send_message.call_args.kwargs
        self.assertEqual(kwargs['QueueUrl'],self.url)
        with patch.object(dispatcher,'APPROVED',s.r.APPROVED,create=True):
            self.assertEqual(parse(kwargs['MessageBody'],s.r.ACCOUNT,s.RAW)['batch_id'],'B004')
        self.assertEqual(self.row['batches']['B004']['state'],'COMMITTED')

    def test_read_only(self):
        self.table.get_item.side_effect = [dict(Item=self.slot),dict(Item=self.ledger)]
        s.run(self.session,'verify')
        self.api.invoke.assert_not_called()
        self.api.send_message.assert_not_called()
        self.table.put_item.assert_not_called()

    def test_repeat_blocked(self):
        self.table.get_item.return_value=dict(Item=self.ledger)
        self.assertRaises(RuntimeError,s.run,self.session,'probe')
        self.api.send_message.assert_not_called()

    def test_wrong_asl(self):
        self.api.describe_state_machine.return_value['definition']='{}'
        self.assertRaises(RuntimeError,s.run,self.session,'probe')
        self.session.resource.assert_not_called()

    def test_wrong_queue(self):
        self.api.get_function_configuration.return_value['Environment']['Variables']['QUEUE_URL']='main'
        self.assertRaises(RuntimeError,s.run,self.session,'probe')
        self.session.resource.assert_not_called()

    def test_bad_execution(self):
        for edit in [dict(output='{}'),dict(input='{}'),dict(status='FAILED'),dict(executionArn='other')]:
            self.assertRaises(RuntimeError,s.check,self.row,self.ledger,self.slot,self.wf,dict(self.result,**edit))

    def test_wrong_owner_or_revision(self):
        self.assertRaises(RuntimeError,s.check,self.row,self.ledger,dict(self.slot,owner='other'),self.wf,self.result)
        self.assertRaises(RuntimeError,s.check,self.row,dict(self.ledger,rev=5),self.slot,self.wf,self.result)
