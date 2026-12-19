import io
import json
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4
from infrastructure import e2e_dispatch as d


class DispatchIntegration(unittest.TestCase):
    def setUp(self):
        self.bucket='ws-retail-e2e-storage-scratch-example'
        self.run_id=str(uuid4())
        self.report=dict(batch_id='B005',run=self.run_id,manifest_version=d.q.VERSION,
                         sha256=d.q.etl.SHA,state='QUARANTINED',rows=7,files=[],errors=d.q.etl.ERRORS)
        self.validation=dict(batch_id='B005',manifest_version=d.q.VERSION,manifest_sha256=d.q.etl.SHA,
                             state='VALIDATED',source_rows=7,file_count=5)
        self.s3=Mock()

    def read(self):
        ns={'__name__':'test_reader'}
        exec(d.reader(),ns)
        blob=json.dumps(self.report).encode()
        self.s3.get_object.return_value=dict(Body=io.BytesIO(blob),ContentLength=len(blob))
        return ns['read'](dict(validation=self.validation,run=self.run_id),self.s3,self.bucket)

    def test_plan(self):
        d.run('plan')
        resources=d.template()['Resources']
        self.assertEqual(len(resources),10)
        self.assertEqual({r['Type'] for r in resources.values()},
            {'AWS::IAM::Role','AWS::Lambda::Function','AWS::Logs::LogGroup','AWS::SQS::Queue',
             'AWS::DynamoDB::Table','AWS::StepFunctions::StateMachine'})

    def test_workflow(self):
        states=d.definition()['States']
        self.assertEqual(states['PrepareRun']['Parameters'],{'run.$':'States.UUID()'})
        self.assertEqual(states['RunGlueJob']['Parameters']['JobName'],'ws-retail-e2e-etl')
        self.assertEqual(states['RunGlueJob']['Resource'],'arn:aws:states:::glue:startJobRun.sync')
        self.assertNotIn('SubmitCommit',states)
        self.assertEqual(states['CheckDataQuality']['Default'],'ReportError')
        self.assertEqual(states['ReadQualityReport']['Resource'],d.q.FN+d.READER)

    def test_permissions(self):
        r=d.template()['Resources']
        grants=r['EchoRole']['Properties']['Policies'][0]['PolicyDocument']['Statement']
        self.assertEqual(grants[1]['Resource'],d.ARN)
        self.assertNotIn('redshift',str(grants).lower())
        self.assertNotIn('s3:PutObject',str(r['ReaderRole']))

    def test_prior_report(self):
        self.report['run']=d.q.RUN
        with self.assertRaises(ValueError):
            self.read()

    def test_bad_version(self):
        self.validation['manifest_version']='other'
        with self.assertRaises(ValueError):
            self.read()
        self.s3.get_object.assert_not_called()

    def test_bad_errors(self):
        self.report['errors']=self.report['errors'][:-1]
        with self.assertRaises(ValueError):
            self.read()

    def test_unexpected_file(self):
        self.report['files']=['bad']
        with self.assertRaises(ValueError):
            self.read()

    def test_generated_consumer(self):
        ns={'__name__':'index'}
        exec(d.template()['Resources']['Consumer']['Properties']['Code']['ZipFile'],ns)
        wf=d.q.base.PREFIX+'Echo-local'
        arn=wf.replace(':stateMachine:',':execution:')+':'+d.q.NAME
        event=dict(batch_id='B005',sequence_no=5,bucket=d.q.RAW,key='B005/manifest.json',
                   version_id=d.q.VERSION,expected_sha256=d.q.etl.SHA,owner='test',execution_name=d.q.NAME)
        payload=json.dumps(event,sort_keys=True,separators=(',',':'))
        slot=dict(pk='LOCK#PIPELINE',phase='STARTED',workflow_arn=wf,owner='test',
                  execution_name=d.q.NAME,execution_arn=arn,payload_json=payload)
        batches={b:dict(state='COMMITTED',sha256=s) for b,s in ns['APPROVED'].items()}
        batches['B005'].update(state='IN_PROGRESS',manifest_version=d.q.VERSION,owner='test')
        row=dict(pk='STATE#PIPELINE',committed=4,rev=5,batches=batches)
        out=dict(event,validation=self.validation,etl=dict(run=self.run_id),glue=dict(JobRunId='jr'),
                 quality=self.read())
        result=dict(name=d.q.NAME,executionArn=arn,stateMachineArn=wf,status='SUCCEEDED',
                    input=payload,output=json.dumps(out))
        with patch.dict(ns['os'].environ,{'WORKFLOW_ARN':wf,'SCRATCH':self.bucket}):
            after=ns['outcome'](row,slot,result,ns['APPROVED'],wf,d.ACCOUNT)
            self.assertEqual((after['rev'],after['committed']),(6,4))
            self.assertEqual(after['batches']['B005']['report_bucket'],self.bucket)
            out['quality']['report_bucket']=d.q.etl.QUARANTINE
            result['output']=json.dumps(out)
            with self.assertRaises(ValueError):
                ns['outcome'](row,slot,result,ns['APPROVED'],wf,d.ACCOUNT)

    def test_no_start(self):
        with self.assertRaises(RuntimeError):
            d.run('start',Mock())

    @patch.object(d.wh,'access')
    @patch.object(d.wh,'bindings')
    def test_preview(self,bindings,access):
        bindings.return_value=dict(ScratchBucket=self.bucket)
        session=Mock()
        api=session.client.return_value
        api.validate_state_machine_definition.return_value={'result':'OK'}
        d.run('preview',session)
        api.start_execution.assert_not_called()
        api.send_message.assert_not_called()
        api.start_job_run.assert_not_called()
