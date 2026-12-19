import unittest
from unittest.mock import Mock, patch
from infrastructure import alert_drill as d


class DrillTests(unittest.TestCase):
    def test_isolated(self):
        d.run('plan')
        self.assertEqual(list(d.template()['Resources']), ['EmailDrill'])
        props = d.properties()
        self.assertEqual(props['AlarmActions'], [d.sns.ARN])
        self.assertEqual((props['Threshold'],props['ComparisonOperator'],props['TreatMissingData']),
                         (0,'LessThanThreshold','notBreaching'))

    def test_drift(self):
        value = dict(d.properties(),AlarmArn=d.dashboard.PREFIX+d.NAME,StateValue='OK')
        d.check_alarm(value)
        for k,v in [('StateValue','ALARM'),('AlarmArn','other'),('Threshold',1),
                    ('OKActions',['other']),('AlarmActions',[]),('ActionsEnabled',False)]:
            with self.subTest(k=k), self.assertRaises(RuntimeError):
                d.check_alarm(dict(value,**{k:v}))

    def session(self):
        session = Mock(region_name=d.REGION)
        session.client.return_value.get_caller_identity.return_value = {'Account':d.ACCOUNT}
        return session

    def test_collision(self):
        session = self.session()
        session.client.return_value.describe_alarms.return_value={'CompositeAlarms':[{}]}
        with self.assertRaises(RuntimeError):
            d.run('preview',session)

    @patch.object(d.dashboard,'run')
    def test_preview(self, verify):
        session = self.session()
        session.client.return_value.describe_alarms.return_value={'MetricAlarms':[]}
        d.run('preview',session)
        verify.assert_called_once_with('verify',session)
        session.client.return_value.set_alarm_state.assert_not_called()

    @patch.object(d.sns,'run')
    def test_repeat_blocked(self, check):
        session = self.session()
        api = session.client.return_value
        api.describe_alarms.return_value={'MetricAlarms':[dict(d.properties(),
            AlarmArn=d.dashboard.PREFIX+d.NAME, StateValue='OK',AlarmConfigurationUpdatedTimestamp=1)]}
        api.describe_stack_resource.return_value={'StackResourceDetail':dict(
            PhysicalResourceId=d.NAME,ResourceType='AWS::CloudWatch::Alarm',ResourceStatus='CREATE_COMPLETE')}
        api.describe_alarm_history.return_value={'AlarmHistoryItems':[]}
        d.run('ready',session)
        api.describe_alarm_history.return_value={'AlarmHistoryItems':[{}]}
        with self.assertRaises(RuntimeError):
            d.run('ready',session)
        api.set_alarm_state.assert_not_called()
