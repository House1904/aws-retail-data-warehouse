import json
import unittest
from infrastructure import quarantine_sandbox as q


class SandboxTests(unittest.TestCase):
    def setUp(self):
        self.main = dict(pk=q.r.KEY,rev=5,committed=4,batches={
            b:dict(state='COMMITTED',sha256=sha) for b,sha in q.r.APPROVED.items()})
        self.main['batches']['B005'].update(state='QUARANTINED',error_count=5,
                                             manifest_version=q.VERSION,run=q.RUN)
        self.wf=q.base.PREFIX+'Echo-test'
        event=dict(batch_id='B005',sequence_no=5,bucket=q.RAW,key='B005/manifest.json',
                   version_id=q.VERSION,expected_sha256=q.etl.SHA,owner='test',execution_name=q.NAME)
        self.out=dict(event,validation=dict(state='VALIDATED',batch_id='B005',
            manifest_version=q.VERSION,manifest_sha256=q.etl.SHA,source_rows=7,file_count=5),
            etl=dict(run=q.RUN),quality=dict(batch_id='B005',state='QUARANTINED',run=q.RUN,
            error_count=5,file_count=0,rows=7,report_bucket=q.etl.QUARANTINE,
            report_key=f'reports/B005/{q.RUN}.json'))
        self.result=dict(input=json.dumps(event),executionArn=q.execution_arn(self.wf,q.NAME),
                         stateMachineArn=self.wf,status='SUCCEEDED')

    def final(self):
        return q.expected(self.main,self.wf,dict(self.result,output=json.dumps(self.out)))

    def test_seed_and_final(self):
        self.assertNotIn('B005',q.seed(self.main)['batches'])
        row=self.final()
        self.assertEqual((row['rev'],row['committed']),(6,4))
        self.assertEqual(row['batches']['B005']['state'],'QUARANTINED')
        self.assertEqual(self.main['rev'],5)

    def test_version(self):
        self.main['batches']['B005']['manifest_version']='different'
        with self.assertRaises(RuntimeError):
            q.seed(self.main)

    def test_wrong_errors(self):
        self.out['quality']['error_count']=4
        with self.assertRaises(RuntimeError):
            self.final()

    def test_warehouse(self):
        self.out['warehouse']={}
        with self.assertRaises(RuntimeError):
            self.final()

    def test_wrong_machine(self):
        self.result['stateMachineArn']=q.access.a.workflow.ARN
        with self.assertRaises(RuntimeError):
            self.final()

    def test_tasks(self):
        states=q.definition()['States']
        self.assertEqual({k:v['Resource'] for k,v in states.items() if v['Type']=='Task'},q.TASKS)
        self.assertEqual(states['PrepareRun']['Result'],dict(run=q.RUN))
        self.assertNotIn('mode',states['ReadQualityReport']['Parameters'])
        self.assertEqual(states['OnlyB005']['Default'],'WrongInput')

    def test_isolation(self):
        doc=q.template()
        self.assertEqual(doc,json.loads(q.PATH.read_text(encoding='utf8')))
        res=doc['Resources']
        self.assertEqual(len(res),7)
        self.assertEqual(res['Ledger']['Properties']['TableName'],q.STACK)
        self.assertEqual(res['Queue']['Properties']['QueueName'],q.STACK)
        roles=json.dumps([res[k] for k in ('Role','EchoRole')])
        for token in ('redshift','glue:','ws-retail-control','ws-retail-manifests','s3:PutObject'):
            self.assertNotIn(token,roles)
        self.assertIn('dynamodb:EnclosingOperation',roles)
        self.assertIn('sqs:DeleteMessage',roles)
