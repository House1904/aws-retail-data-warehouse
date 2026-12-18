import io
import json
import os
import unittest
from copy import deepcopy
from unittest.mock import Mock, patch
from infrastructure import finish_sandbox as s
from lambdas.dispatch_finish import outcome


class FinishSandboxTests(unittest.TestCase):
    def setUp(self):
        self.wf = s.PREFIX+'Echo-test'
        self.main = dict(pk=s.r.KEY,rev=5,committed=4,batches={
            b:dict(sha256=h,state='QUARANTINED' if b=='B005' else 'COMMITTED',
                   manifest_version='v'+b) for b,h in s.r.APPROVED.items()})
        self.doc = s.template()
        self.resources = self.doc['Resources']
        self.ns = {'__package__':''}
        exec(self.resources['Consumer']['Properties']['Code']['ZipFile'],self.ns)
        for p in (patch.dict(os.environ,WORKFLOW_ARN=self.wf),patch('builtins.print')):
            p.start()
            self.addCleanup(p.stop)

    def case(self,b,prior):
        name = 'ws-'+b+'-'+s.r.APPROVED[b]
        arn = s.execution_arn(self.wf,name)
        event = dict(batch_id=b,sequence_no=int(b[1:]),bucket=s.RAW,key=b+'/manifest.json',
                     version_id='v'+b,owner='owner',expected_sha256=s.r.APPROVED[b],execution_name=name)
        body = json.dumps(event,sort_keys=True,separators=(',',':'))
        slot = dict(pk=s.r.SLOT,owner='owner',phase='STARTED',workflow_arn=self.wf,execution_name=name,
                    execution_arn=arn,payload_json=body)
        result = dict(input=body,name=name,executionArn=arn,stateMachineArn=self.wf)
        if b=='B003':
            result.update(status='FAILED',error='SandboxFailure')
        else:
            def resolve(obj):
                return {k[:-2] if k.endswith('.$') else k:
                        event[v[2:]] if k.endswith('.$') else resolve(v) if isinstance(v,dict) else v
                        for k,v in obj.items()}
            result.update(status='SUCCEEDED',output=json.dumps(resolve(s.ASL['States'][b]['Parameters'])))
        claim = deepcopy(prior)
        claim['rev'] += 1
        claim['batches'][b] = dict(owner='owner',state='IN_PROGRESS',sha256=s.r.APPROVED[b],
                                   manifest_version='v'+b)
        return claim,slot,result

    def test_artifact(self):
        self.assertEqual(json.loads(s.PATH.read_bytes()),self.doc)
        self.assertEqual(len(self.resources),7)
        self.assertEqual({v['Type'] for v in s.ASL['States'].values()},{'Choice','Pass','Fail'})
        self.assertNotIn('Policies',self.resources['EchoRole']['Properties'])
        self.assertEqual(self.resources['Consumer']['Properties']['Environment']['Variables']['WORKFLOW_ARN'],
                         {'Ref':'Echo'})

    def test_scoped_grants(self):
        rules = self.resources['Role']['Properties']['Policies'][0]['PolicyDocument']['Statement']
        for g in rules:
            for action in g['Action']:
                if action.startswith(('sqs:', 'dynamodb:')):
                    name = 'Queue' if action.startswith('sqs:') else 'Ledger'
                    self.assertEqual(g['Resource'],{'Fn::GetAtt':[name,'Arn']})
                if action=='states:DescribeExecution':
                    self.assertIn('${Echo.Name}',g['Resource']['Fn::Sub'])
                if action=='states:StartExecution':
                    self.assertEqual(g['Resource'],{'Ref':'Echo'})
                self.assertFalse(action.startswith(('glue:', 'redshift-data:', 's3:Put')))

    def test_bundle_outcomes(self):
        row = s.initial(self.main,False)
        for b in ('B004','B005'):
            claim,slot,result = self.case(b,row)
            args = (claim,slot,result,s.r.APPROVED,self.wf,s.r.ACCOUNT)
            self.assertRaises(ValueError,outcome,*args)
            actual = self.ns['outcome'](*args)
            self.assertEqual(actual,s.expected(row,self.main,b,result))
            row = actual
        self.assertEqual((row['rev'],row['committed']),(7,4))
        self.assertEqual(row['batches']['B005']['error_count'],5)

    def test_wrong_binding(self):
        claim,slot,res = self.case('B004',s.initial(self.main,False))
        with patch.dict(os.environ,WORKFLOW_ARN='other'):
            self.assertRaises(ValueError,self.ns['outcome'],claim,slot,res,s.r.APPROVED,self.wf,s.r.ACCOUNT)

    def test_invalid_evidence(self):
        claim,slot,res = self.case('B004',s.initial(self.main,False))
        out = json.loads(res['output'])
        out['commitResult']['Status']='FAILED'
        res['output']=json.dumps(out)
        self.assertRaises(ValueError,self.ns['outcome'],claim,slot,res,s.r.APPROVED,self.wf,s.r.ACCOUNT)

    def test_failure_no_write(self):
        claim,slot,res = self.case('B003',s.initial(self.main,True))
        api = Mock()
        api.describe_execution.return_value = res
        env = dict(WORKFLOW_ARN=self.wf,RAW_BUCKET=s.RAW,ACCOUNT=s.r.ACCOUNT)
        reply = self.ns['complete_started'](api,api,env,slot,api)
        self.assertEqual(reply['state'],'REVIEW')
        api.transact_write_items.assert_not_called()
        api.delete_item.assert_not_called()

    def simulate(self,mode):
        failed = 'failure' in mode
        write = mode in ('probe','failure')
        row = s.initial(self.main,failed)
        replies,reads,results = [],[],[]
        if write:
            reads += [{},{}]
        for b in (['B003'] if failed else ['B004','B005']):
            _,slot,res = self.case(b,row)
            results.append(res)
            row = s.expected(row,self.main,b,res)
            if write:
                reads.append(dict(Item=slot))
                replies.append(dict(state='STARTED',execution=res['executionArn']))
                if failed:
                    replies.append(dict(state='REVIEW',status='FAILED',execution=res['executionArn']))
                    reads.append(dict(Item=slot))
                else:
                    replies.extend([dict(state='FINALIZED',batch_id=b,result=row['batches'][b]['state'],
                                         revision=row['rev'],committed=row['committed']),
                                    dict(state='ACKED',batch_id=b,decision=s.EXPECTED[b])])
                    reads.extend([{},dict(Item=row)]*2)
        reads.extend([dict(Item=slot) if failed else {},dict(Item=row)])
        session = Mock()
        api = session.client.return_value
        db = session.resource.return_value.Table.return_value
        db.get_item.side_effect = reads
        api.invoke.side_effect = [dict(StatusCode=200,Payload=io.BytesIO(json.dumps(v).encode())) for v in replies]
        api.describe_execution.side_effect = results
        api.list_executions.return_value = dict(executions=[])
        with patch.object(s,'deployed',return_value=(self.wf,'sandbox')), \
             patch.object(s.sqs_replay_probe,'snapshot',return_value=self.main):
            s.run(session,mode)
        self.assertEqual(api.invoke.call_count,len(replies))
        self.assertEqual(db.put_item.call_count,int(write))
        self.assertEqual(api.send_message.call_count,(1 if failed else 2) if write else 0)

    def test_probe(self):
        self.simulate('probe')

    def test_failure(self):
        self.simulate('failure')

    def test_readonly_verify(self):
        self.simulate('verify')
        self.simulate('verify-failure')

    def test_repeated_seed_blocked(self):
        session = Mock()
        db = session.resource.return_value.Table.return_value
        db.get_item.return_value = dict(Item=self.main)
        with patch.object(s,'deployed',return_value=(self.wf,'sandbox')), \
             patch.object(s.sqs_replay_probe,'snapshot',return_value=self.main):
            self.assertRaises(RuntimeError,s.run,session,'probe')
        db.put_item.assert_not_called()
        session.client.return_value.invoke.assert_not_called()
