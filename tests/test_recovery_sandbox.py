import hashlib
import io
import json
import unittest
from copy import deepcopy
from unittest.mock import Mock, patch
from infrastructure import recovery_sandbox as s


class Conditional(Exception):
    response={'Error':{'Code':'ConditionalCheckFailedException'}}


class Missing(Exception):
    response={'Error':{'Code':'ExecutionDoesNotExist'}}


class RecoverySandboxTests(unittest.TestCase):
    def setUp(self):
        self.doc=s.template()
        self.ns={'__package__':''}
        exec(self.doc['Resources']['Consumer']['Properties']['Code']['ZipFile'],self.ns)
        self.blob=b'{"batch_id":"B004","sequence_no":4}'
        sha=hashlib.sha256(self.blob).hexdigest()
        self.ns['APPROVED']['B004']=sha
        self.wf=s.PREFIX+'Echo-test'
        self.env=dict(MODE='LIVE',TABLE=s.STACK,RAW_BUCKET=s.RAW,WORKFLOW_ARN=self.wf,ACCOUNT=s.r.ACCOUNT)
        self.session=Mock()
        self.api=self.session.client.return_value
        self.db=self.session.resource.return_value.Table.return_value
        self.items={}
        self.found=None
        for p in [patch.dict(s.r.APPROVED,B004=sha),patch.object(s.ready,'NAME','ws-B004-'+sha),
                  patch.object(s,'deployed',return_value=self.wf),patch('builtins.print'),
                  patch.object(s,'fetch',return_value=(self.blob,'version'))]:
            p.start()
            self.addCleanup(p.stop)
        self.main=dict(pk=s.r.KEY,rev=5,committed=4,batches={
            b:dict(sha256=h,state='QUARANTINED' if b=='B005' else 'COMMITTED',
                   manifest_version='version') for b,h in s.r.APPROVED.items()})
        p=patch.object(s.sqs_replay_probe,'snapshot',return_value=self.main)
        p.start()
        self.addCleanup(p.stop)
        self.arn=s.execution_arn(self.wf,s.ready.NAME)
        self.db.get_item.side_effect=lambda Key,ConsistentRead:dict(Item=deepcopy(self.items.get(Key['pk'])))
        self.db.put_item.side_effect=self.put
        self.db.update_item.side_effect=self.update
        self.api.list_executions.side_effect=lambda **kw:dict(executions=[self.found] if self.found else [])
        self.api.start_execution.side_effect=self.start
        self.api.describe_execution.side_effect=self.describe
        self.api.invoke.side_effect=self.invoke

    def put(self,Item,ConditionExpression,**kw):
        if Item['pk'] in self.items:
            raise Conditional()
        self.items[Item['pk']]=deepcopy(Item)

    def update(self,Key,ExpressionAttributeValues,**kw):
        v=ExpressionAttributeValues
        slot=self.items[Key['pk']]
        if ':starting' in v:
            self.assertEqual(v[':arn'],slot.pop('execution_arn'))
            self.assertEqual(slot['owner'],v[':owner'])
            slot['phase']='STARTING'
        else:
            self.assertEqual(slot['phase'],'STARTING')
            slot.update(phase='STARTED',execution_arn=v[':a'])

    def start(self,stateMachineArn,name,input):
        self.assertIsNone(self.found)
        self.found=dict(stateMachineArn=stateMachineArn,name=name,input=input,output=input,
                        status='SUCCEEDED',executionArn=self.arn)
        return dict(executionArn=self.arn)

    def describe(self,executionArn):
        self.assertEqual(executionArn,self.arn)
        if not self.found:
            raise Missing()
        return self.found

    def invoke(self,**kwargs):
        reply=self.ns['dispatch'](self.db,None,self.api,self.env,'tick',int(s.time.time()),None)
        return dict(StatusCode=200,Payload=io.BytesIO(json.dumps(reply).encode()))

    def seed(self):
        ledger,slot=s.fixture(self.main,self.wf,self.blob,'owner',1000)
        self.items={s.r.KEY:ledger,s.r.SLOT:slot}

    def recover(self,now=1000):
        return self.ns['recover'](self.db,self.api,self.env,now)

    def test_template(self):
        self.assertEqual(json.loads(s.PATH.read_bytes()),self.doc)
        res=self.doc['Resources']
        self.assertEqual(set(res),{'Consumer','Ledger','Logs','Echo','Role','EchoRole'})
        self.assertEqual(res['Consumer']['Properties']['Code'],
                         s.ready.template()['Resources']['Consumer']['Properties']['Code'])
        self.assertEqual(json.loads(res['Echo']['Properties']['DefinitionString']),
                         {'StartAt':'Echo','States':{'Echo':{'Type':'Pass','End':True}}})

    def test_scope(self):
        rules=self.doc['Resources']['Role']['Properties']['Policies'][0]['PolicyDocument']['Statement']
        for g in rules:
            for a in g['Action']:
                self.assertFalse(a.startswith(('sqs:','s3:','glue:','redshift-data:')))
                if a.startswith('dynamodb:'):
                    self.assertEqual(g['Resource'],{'Fn::GetAtt':['Ledger','Arn']})
                    if a!='dynamodb:GetItem':
                        self.assertEqual(g['Condition']['ForAllValues:StringEquals']['dynamodb:LeadingKeys'],[s.r.SLOT])
                if a=='states:StartExecution':
                    self.assertEqual(g['Resource'],{'Ref':'Echo'})

    def test_two_ticks_one_start(self):
        s.run(self.session,'probe')
        self.api.start_execution.assert_called_once()
        self.assertEqual(self.api.invoke.call_count,2)
        self.assertEqual(self.items[s.r.SLOT]['phase'],'STARTED')
        self.assertEqual(self.items[s.r.KEY]['committed'],3)
        self.assertEqual(self.main['rev'],5)

    def test_verify_no_write(self):
        s.run(self.session,'probe')
        self.session.reset_mock()
        s.run(self.session,'verify')
        self.db.put_item.assert_not_called()
        self.db.update_item.assert_not_called()
        self.api.invoke.assert_not_called()

    def test_repeated_probe(self):
        self.seed()
        self.assertRaises(RuntimeError,s.run,self.session,'probe')
        self.api.invoke.assert_not_called()

    def test_no_marker(self):
        self.seed()
        self.assertRaises(RuntimeError,s.run,self.session,'verify')

    def test_wrong_owner(self):
        self.seed()
        self.items[s.r.SLOT]['owner']='stranger'
        self.assertRaises(ValueError,self.recover)
        self.api.start_execution.assert_not_called()

    def test_conflicting_execution(self):
        self.seed()
        self.found=dict(executionArn=self.arn,stateMachineArn=self.wf,input='{}')
        self.assertRaises(ValueError,self.recover)
        self.db.update_item.assert_not_called()

    def test_wrong_workflow(self):
        self.seed()
        self.items[s.r.SLOT]['workflow_arn']='other'
        self.assertRaises(ValueError,self.recover)
        self.api.describe_execution.assert_not_called()

    def test_age_guards(self):
        self.seed()
        self.assertEqual(self.recover(939)['state'],'CHECK_PENDING')
        self.assertEqual(self.recover(1781)['state'],'REVIEW')
        self.api.start_execution.assert_not_called()

    def test_duplicate_execution_history(self):
        self.api.list_executions.side_effect=None
        self.api.list_executions.return_value=dict(executions=[dict(executionArn=self.arn)]*2)
        self.assertRaises(RuntimeError,s.single,self.api,self.wf,self.arn)

    def test_preview(self):
        s.run(self.session,'preview')
        self.api.invoke.assert_not_called()
        self.session.resource.assert_not_called()
