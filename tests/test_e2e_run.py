import io
import json
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4
from infrastructure import e2e_run as r

q = r.q


class E2ERun(unittest.TestCase):
    def setUp(self):
        self.main = dict(pk=q.r.KEY,rev=5,committed=4,batches={
            'B005':dict(manifest_version=q.VERSION,run=q.RUN,state='QUARANTINED',
                        error_count=5,sha256=q.etl.SHA)})
        self.wf = q.base.PREFIX+'Echo-test'
        self.arn = q.execution_arn(self.wf,q.NAME)
        self.bucket = 'ws-retail-e2e-storage-scratch-example'
        self.token = str(uuid4())
        event = dict(batch_id='B005',sequence_no=5,bucket=q.RAW,key='B005/manifest.json',
                     version_id=q.VERSION,expected_sha256=q.etl.SHA,owner='test',execution_name=q.NAME)
        v = dict(batch_id='B005',state='VALIDATED',manifest_version=q.VERSION,
                 manifest_sha256=q.etl.SHA,source_rows=7,file_count=5)
        quality = dict(state='QUARANTINED',batch_id='B005',run=self.token,rows=7,file_count=0,
                       error_count=5,report_bucket=self.bucket,
                       report_key='quarantine/reports/B005/'+self.token+'.json')
        self.out = dict(event,validation=v,etl=dict(run=self.token),quality=quality,glue=dict(Id='new'))
        self.result = dict(status='SUCCEEDED',name=q.NAME,executionArn=self.arn,stateMachineArn=self.wf,
                           input=json.dumps(event),output=json.dumps(self.out))
        self.db,self.sqs = Mock(),Mock()

    def evidence(self):
        self.result['output'] = json.dumps(self.out)
        return r.evidence(self.main,self.wf,self.result,self.bucket)

    def test_plan(self):
        r.run('plan')
        with self.assertRaises(RuntimeError):
            r.run('retry')

    def test_seed_and_queue(self):
        self.sqs.send_message.return_value = dict(MessageId='one')
        r.send(self.db,self.sqs,self.main)
        self.db.put_item.assert_called_once_with(Item=q.seed(self.main),ConditionExpression='attribute_not_exists(pk)')
        args = self.sqs.send_message.call_args.kwargs
        self.assertEqual(args['QueueUrl'],r.d.URL)
        self.assertEqual(json.loads(args['MessageBody'])['detail']['object'],
                         {'key':'B005/manifest.json','version-id':q.VERSION})
        self.assertEqual(self.main['rev'],5)

    def test_no_duplicate(self):
        self.db.put_item.side_effect = RuntimeError('existing seed')
        with self.assertRaises(RuntimeError):
            r.send(self.db,self.sqs,self.main)
        self.sqs.send_message.assert_not_called()

    def test_tick_target(self):
        fn = Mock()
        fn.invoke.return_value = dict(StatusCode=200,Payload=io.BytesIO(b'{"state":"ACKED"}'))
        self.assertEqual(r.tick(fn)['state'],'ACKED')
        fn.invoke.assert_called_once_with(FunctionName='ws-retail-e2e-dispatch',
            InvocationType='RequestResponse',Payload=b'{"action":"tick"}')

    def test_evidence(self):
        row,token,_ = self.evidence()
        self.assertEqual((row['rev'],row['committed'],row['batches']['B005']['error_count'],token),
                         (6,4,5,self.token))

    def test_wrong_bucket(self):
        self.out['quality']['report_bucket']='other'
        with self.assertRaises(RuntimeError):
            self.evidence()

    def test_no_warehouse(self):
        self.out['warehouse']={}
        with self.assertRaises(RuntimeError):
            self.evidence()

    def test_failure(self):
        self.result['status']='FAILED'
        with self.assertRaises(RuntimeError):
            self.evidence()

    def test_inventory(self):
        glue,s3 = Mock(),Mock()
        args = [r.etl.arguments(b,str(uuid4())) for b in ('B004','B005')]
        args.append(r.etl.arguments('B005',self.token))
        jobs = [dict(Id=i,JobRunState='SUCCEEDED',Arguments=a) for i,a in zip(('1','2','new'),args)]
        glue.get_job_runs.return_value=dict(JobRuns=jobs)
        keys=[r.etl.storage.key(),r.etl.receipt('B004'),r.etl.receipt('B005')]
        files=[{'a','b','c','d'},{'e'},{'f'}]
        s3.list_objects_v2.return_value=dict(Contents=[dict(Key=k) for k in keys+list('abcdef')])
        def check(token):
            with patch.object(r.etl,'read',side_effect=[json.dumps(a) for a in args[:2]]), \
                 patch.object(r.etl,'outputs',side_effect=files):
                r.inventory(s3,glue,self.bucket,token,self.out['glue'])
        check(self.token)
        with self.assertRaises(RuntimeError):
            check(args[1]['--RUN_TOKEN'])
        jobs[2]['Id']='other'
        with self.assertRaises(RuntimeError):
            check(self.token)
        jobs.append(jobs[1])
        with self.assertRaises(RuntimeError):
            check(self.token)

    def test_finish_then_read_only_verify(self):
        session = Mock()
        sf = session.client.return_value
        sf.list_executions.return_value=dict(executions=[dict(executionArn=self.arn)])
        sf.describe_execution.return_value=self.result
        final = self.evidence()[0]
        row = q.seed(self.main)
        row['rev']=5
        row['batches']['B005']=dict(owner='test',sha256=q.etl.SHA,manifest_version=q.VERSION,state='IN_PROGRESS')
        lock = dict(owner='test',workflow_arn=self.wf,execution_name=q.NAME,phase='STARTED',
                    execution_arn=self.arn,payload_json=self.result['input'])
        replies=[dict(state='FINALIZED',batch_id='B005',result='QUARANTINED',revision=6,committed=4),
                 dict(state='ACKED',batch_id='B005',decision='QUARANTINED')]
        with patch.object(r,'inventory'), patch.object(r,'counters',return_value={'visible':0}), \
             patch.object(q.base,'read',side_effect=[row,lock]+[final,None]*5), \
             patch.object(r,'tick',side_effect=replies) as tick:
            for action in ('finish','verify'):
                r.process(action,session,self.db,self.main,self.bucket,self.wf,Mock())
                self.assertEqual(tick.call_count,2)
