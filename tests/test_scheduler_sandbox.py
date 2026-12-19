import json
import os
import sys
import unittest
from unittest.mock import Mock, patch
from infrastructure import scheduler_sandbox as s


class SchedulerSandbox(unittest.TestCase):
    def setUp(self):
        self.doc=s.template()
        self.r=self.doc['Resources']
        self.when='2030-01-01T12:30:00'
        self.event=dict(action='tick',schedule=s.ARN,scheduled=self.when+'Z',execution='id')
        self.row=dict(self.event,pk=s.KEY,state='EMPTY',request='req')
        self.ns={'__name__':'index','__package__':''}
        exec(self.r['Consumer']['Properties']['Code']['ZipFile'],self.ns)

    def test_plan(self):
        s.run('plan')
        self.assertEqual(len(self.r),8)
        self.assertEqual(self.doc['Parameters']['ScheduleState']['Default'],'DISABLED')
        spec=self.r['Schedule']['Properties']
        self.assertEqual(spec['ScheduleExpression'],{'Fn::Sub':'at(${When})'})
        self.assertEqual(spec['Target']['RetryPolicy']['MaximumRetryAttempts'],0)

    def test_restrict(self):
        policy=json.dumps(self.r['Role'])
        for word in ('sqs:DeleteMessage','s3:', 'glue:', 'states:', 'redshift:', 'ws-retail-control'):
            self.assertNotIn(word,policy)
        self.assertIn(s.GROUP,json.dumps(self.r['ScheduleRole']))

    def test_tick(self):
        boto=Mock()
        boto.client.return_value.receive_message.return_value={}
        with patch.dict(sys.modules,boto3=boto), patch.dict(os.environ,WHEN=self.when,TABLE=s.STACK,
              QUEUE_URL=s.URL,MODE='LIVE',WORKFLOW_ARN='disabled-for-terminal-replay'):
            result=self.ns['handler'](self.event,Mock(aws_request_id='req'))
        self.assertEqual(result,{'state':'EMPTY'})
        table=boto.resource.return_value.Table.return_value
        table.put_item.assert_called_with(Item=self.row,ConditionExpression='attribute_not_exists(pk)')
        table.delete_item.assert_called_once()

    def test_wrong_schedule(self):
        with patch.dict(sys.modules,boto3=Mock()),self.assertRaises(ValueError):
            self.ns['handler'](dict(self.event,schedule='other'),Mock())

    def test_wrong_time(self):
        with patch.dict(sys.modules,boto3=Mock()),patch.dict(os.environ,WHEN='other'),self.assertRaises(ValueError):
            self.ns['handler'](self.event,Mock())

    def test_failed_tick(self):
        boto=Mock()
        self.ns['dispatch_handler']=Mock(return_value={'state':'BUSY'})
        with patch.dict(sys.modules,boto3=boto),patch.dict(os.environ,WHEN=self.when),self.assertRaises(ValueError):
            self.ns['handler'](self.event,Mock())
        boto.resource.assert_not_called()

    def test_receipt(self):
        s.receipt([self.row],self.when)
        for rows in ([],[self.row,{'pk':'LOCK#PIPELINE'}],[dict(self.row,state='BUSY')]):
            with self.assertRaises(RuntimeError):
                s.receipt(rows,self.when)

    def test_target(self):
        t=dict(Arn=s.FN,RoleArn='role',Input=json.dumps(s.INPUT),
               RetryPolicy=dict(MaximumEventAgeInSeconds=60,MaximumRetryAttempts=0))
        spec=dict(Arn=s.ARN,State='DISABLED',ScheduleExpression='at('+self.when+')',
                  ScheduleExpressionTimezone='UTC',FlexibleTimeWindow=dict(Mode='OFF'),Target=t)
        s.check_schedule(spec,'role',self.when,'DISABLED')
        t['Arn']=s.gate.access.a.FN
        with self.assertRaises(RuntimeError):
            s.check_schedule(spec,'role',self.when,'DISABLED')

    def test_preview(self):
        with patch.object(s.gate,'audit'),patch.object(s.gate.access.a,'snapshot'):
            session=Mock()
            s.run('preview',session)
            session.client.assert_not_called()
