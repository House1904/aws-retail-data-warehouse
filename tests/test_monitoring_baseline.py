import io
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch
from infrastructure import monitoring_baseline as m


class MonitoringTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.clients = {name:Mock() for name in ('cloudwatch','sns','logs','lambda','stepfunctions','glue')}
        self.session.client.side_effect = self.clients.__getitem__
        self.cw = self.clients['cloudwatch']
        self.sns = self.clients['sns']
        self.arn = m.TOPIC+'ws-retail-alerts'
        self.alarm = dict(AlarmName='ws-retail-error',StateValue='OK',ActionsEnabled=True,
                          AlarmActions=[self.arn])
        self.cw.describe_alarms.return_value = dict(MetricAlarms=[self.alarm])
        self.cw.list_dashboards.return_value = dict(DashboardEntries=[])
        self.sns.list_topics.return_value = dict(Topics=[dict(TopicArn=self.arn)])
        self.sns.get_topic_attributes.return_value = dict(Attributes=dict(
            SubscriptionsConfirmed='1',SubscriptionsPending='0',Policy='private-policy'))
        self.groups = {m.LOG_PREFIX+x:7 for x in m.FUNCTIONS}
        self.items = [dict(logGroupName=k,retentionInDays=v) for k,v in self.groups.items()]
        self.clients['logs'].describe_log_groups.return_value = dict(logGroups=self.items)
        self.clients['lambda'].get_function_configuration.side_effect = lambda FunctionName: dict(
            FunctionName=FunctionName,Environment=dict(Variables=dict(KEY='private-value')))
        self.clients['stepfunctions'].describe_state_machine.return_value = {}
        self.clients['glue'].get_job.return_value = dict(Job=dict(Name='ws-retail-etl'))

    def test_plan_offline(self):
        m.run('plan',self.session)
        self.session.client.assert_not_called()

    def test_logging(self):
        self.assertEqual(m.logging(self.session,self.groups),[])

    def test_drift(self):
        self.items[0].pop('retentionInDays')
        self.items[1]['retentionInDays']=30
        self.items.pop()
        self.assertEqual(len(m.logging(self.session,self.groups)),3)

    def test_custom_group(self):
        self.clients['lambda'].get_function_configuration.side_effect=lambda FunctionName: dict(
            FunctionName=FunctionName,LoggingConfig=dict(LogGroup='custom'))
        self.assertEqual(len(m.logging(self.session,self.groups)),4)

    def test_pagination(self):
        self.cw.describe_alarms.side_effect=[dict(NextToken='x'),dict(CompositeAlarms=[self.alarm])]
        self.sns.list_topics.side_effect=[dict(Topics=[dict(TopicArn=m.TOPIC+'other')],NextToken='y'),
                                          dict(Topics=[dict(TopicArn=self.arn)])]
        self.cw.list_dashboards.return_value=dict(DashboardEntries=[dict(DashboardName='ws-retail-ops')])
        self.assertEqual(m.inventory(self.session),(1,1,1,1))
        self.sns.get_topic_attributes.assert_called_once_with(TopicArn=self.arn)
        self.assertEqual(self.cw.describe_alarms.call_args.kwargs['NextToken'],'x')

    def test_repeat_token(self):
        with self.assertRaises(RuntimeError):
            list(m.pages(Mock(return_value={'nextToken':'loop'}),'nextToken'))

    def test_disabled(self):
        self.alarm['ActionsEnabled']=False
        self.assertEqual(m.inventory(self.session)[-1],0)

    def test_pending(self):
        self.sns.get_topic_attributes.return_value['Attributes'].update(
            SubscriptionsConfirmed='0',SubscriptionsPending='1')
        self.assertEqual(m.inventory(self.session)[-1],0)

    def test_missing(self):
        self.cw.describe_alarms.return_value={}
        self.sns.list_topics.return_value={}
        self.assertEqual(m.inventory(self.session),(0,0,0,0))

    def test_denied_fails(self):
        self.sns.list_topics.side_effect=PermissionError()
        with self.assertRaises(PermissionError):
            m.inventory(self.session)

    def test_ledger_changed(self):
        with patch.object(m.access,'run'), patch.object(m.access.a,'snapshot',side_effect=[1,2]):
            with self.assertRaisesRegex(RuntimeError,'ledger changed'):
                m.run('audit',self.session)

    def test_redaction(self):
        buf=io.StringIO()
        with redirect_stdout(buf), patch.object(m.access,'run'), patch.object(m.access.a,'snapshot',return_value=5):
            m.run('audit',self.session)
        self.assertNotIn('private-',buf.getvalue())
        self.assertIn('MONITORING_BASELINE_OK',buf.getvalue())
