import unittest
from unittest.mock import Mock, patch
from infrastructure import cloudwatch_alarms as a


class AlarmTests(unittest.TestCase):
    def setUp(self):
        self.doc = a.template()
        self.items = {v['Properties']['AlarmName']:dict(v['Properties'],StateValue='OK')
                      for v in self.doc['Resources'].values()}
        self.first = next(iter(self.items.values()))

    def test_local(self):
        self.assertEqual(a.plan(),self.doc)
        self.assertEqual(len(self.items),10)
        self.assertTrue(all(v['Type']=='AWS::CloudWatch::Alarm' for v in self.doc['Resources'].values()))

    def test_actions(self):
        for name,p in self.items.items():
            self.assertTrue(name.startswith('ws-retail-'))
            self.assertEqual(p['AlarmActions'],[a.sns.ARN])
            self.assertTrue(p['ActionsEnabled'])
            self.assertEqual(p['TreatMissingData'],'notBreaching')
            self.assertNotIn('OKActions',p)
            self.assertNotIn('InsufficientDataActions',p)

    def test_workflow(self):
        flows = [p for p in self.items.values() if p['Namespace']=='AWS/States']
        self.assertEqual({p['MetricName'] for p in flows},
                         {'ExecutionsFailed','ExecutionsTimedOut','ExecutionsAborted'})
        for p in flows:
            self.assertEqual(p['Dimensions'],[dict(Name='StateMachineArn',Value=a.baseline.FLOW)])

    def test_functions(self):
        errors = [p for p in self.items.values() if p['MetricName']=='Errors']
        self.assertEqual({p['Dimensions'][0]['Value'] for p in errors},
                         {'ws-retail-'+x for x in a.baseline.FUNCTIONS})
        self.assertEqual(self.items['ws-retail-dispatcher-throttles']['MetricName'],'Throttles')

    def test_age(self):
        p = self.items['ws-retail-manifest-age']
        self.assertEqual((p['Threshold'],p['Period'],p['EvaluationPeriods'],p['DatapointsToAlarm']),
                         (900,300,2,2))
        self.assertEqual(p['Dimensions'],[dict(Name='QueueName',Value='ws-retail-manifests')])

    def test_dlq(self):
        p = self.items['ws-retail-manifest-dlq-visible']
        self.assertEqual((p['Statistic'],p['MetricName']),('Maximum','ApproximateNumberOfMessagesVisible'))
        self.assertEqual(p['Dimensions'][0]['Value'],'ws-retail-manifest-dlq')

    def test_drift(self):
        for key,val in [('AlarmActions',['wrong']),('Threshold',1000),('ActionsEnabled',False),
                        ('Dimensions',[]),('OKActions',['other']),('Unit','Count')]:
            with self.subTest(key=key),patch.dict(self.first,{key:val}),self.assertRaises(RuntimeError):
                a.compare(self.doc,self.items)

    def test_state_report(self):
        self.first['StateValue']='ALARM'
        self.assertIn('ALARM',a.compare(self.doc,self.items).values())

    def test_missing(self):
        self.items.popitem()
        with self.assertRaises(RuntimeError):
            a.compare(self.doc,self.items)

    def test_composite_pagination(self):
        cw=Mock()
        cw.describe_alarms.side_effect=[dict(NextToken='more'),dict(CompositeAlarms=[self.first])]
        self.assertIn(self.first['AlarmName'],a.inventory(cw))

    def test_collision(self):
        session=Mock()
        session.client.return_value.describe_alarms.return_value=dict(MetricAlarms=[self.first])
        with patch.object(a.sns,'run'),patch.object(a.baseline.access.a,'snapshot',return_value=5), \
                self.assertRaisesRegex(RuntimeError,'existing project'):
            a.run('preview',session)

    def test_no_writes(self):
        session=Mock()
        session.client.return_value.describe_alarms.return_value={}
        with patch.object(a.sns,'run') as sn,patch.object(a.baseline.access.a,'snapshot',return_value=5):
            a.run('preview',session)
            sn.assert_called_once_with('check-email',session)
        self.assertEqual([x[0] for x in session.client.return_value.method_calls],['describe_alarms'])
