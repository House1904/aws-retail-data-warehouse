import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch
from infrastructure import sns_alerts as s


class TopicTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.sns = Mock()
        cf = Mock()
        self.session.client.side_effect = {'sns':self.sns,'cloudformation':cf}.__getitem__
        cf.describe_stacks.return_value = dict(Stacks=[dict(StackStatus='CREATE_COMPLETE')])
        cf.get_template.return_value = dict(TemplateBody=json.dumps(s.template()))
        cf.describe_stack_resource.return_value = dict(StackResourceDetail=dict(
            ResourceType='AWS::SNS::Topic',PhysicalResourceId=s.ARN))
        self.attrs = dict(TopicArn=s.ARN,Owner=s.ACCOUNT,Policy=json.dumps(s.policy(s.ARN)),
                          SubscriptionsConfirmed='0',SubscriptionsPending='0')
        self.sns.get_topic_attributes.return_value = dict(Attributes=self.attrs)
        self.sub = dict(TopicArn=s.ARN,Protocol='email',SubscriptionArn=s.ARN+':id',
                        Endpoint='private@example.org')
        self.sns.list_subscriptions_by_topic.return_value = dict(Subscriptions=[self.sub])

    def test_offline(self):
        s.run('plan',self.session)
        self.session.client.assert_not_called()
        self.assertEqual({v['Type'] for v in s.template()['Resources'].values()},
                         {'AWS::SNS::Topic','AWS::SNS::TopicPolicy'})

    def test_source(self):
        stmt = s.policy(s.ARN)['Statement'][0]
        self.assertEqual(stmt['Condition']['ArnLike']['aws:SourceArn'],
                         'arn:aws:cloudwatch:ap-southeast-1:472158500761:alarm:ws-retail-*')
        self.assertEqual(stmt['Condition']['StringEquals']['aws:SourceAccount'],s.ACCOUNT)
        self.assertEqual(stmt['Principal'],{'Service':'cloudwatch.amazonaws.com'})
        self.assertEqual(stmt['Action'],'SNS:Publish')

    def test_drift(self):
        for key,value in [('Resource','*'),('Action','SNS:*'),('Condition',{}),('Principal','*')]:
            doc=s.policy(s.ARN)
            doc['Statement'][0][key]=value
            with self.assertRaises(RuntimeError):
                s.check_policy(doc)

    def test_extra_allow(self):
        doc=s.policy(s.ARN)
        doc['Statement'].append({'Effect':'Allow','Action':'*'})
        with self.assertRaises(RuntimeError):
            s.check_policy(doc)

    def test_existing(self):
        self.sns.list_topics.side_effect=[dict(Topics=[],NextToken='next'),
            dict(Topics=[dict(TopicArn=s.ARN)])]
        with self.assertRaises(RuntimeError):
            s.available(self.sns)

    def test_preview(self):
        self.sns.list_topics.return_value=dict(Topics=[dict(TopicArn=s.baseline.TOPIC+'other')])
        with patch.object(s.baseline.access,'run'), patch.object(s.baseline.access.a,'snapshot',return_value=5):
            s.run('preview',self.session)
        self.sns.subscribe.assert_not_called()
        self.sns.publish.assert_not_called()

    def test_verify(self):
        s.verify(self.session)
        self.sns.list_subscriptions_by_topic.assert_not_called()

    def test_pending(self):
        self.attrs['SubscriptionsPending']='1'
        with self.assertRaises(RuntimeError):
            s.verify(self.session,True)

    def test_redacted(self):
        self.attrs['SubscriptionsConfirmed']='1'
        buf=io.StringIO()
        with redirect_stdout(buf):
            s.verify(self.session,True)
        self.assertIn('SNS_EMAIL_CONFIRMED',buf.getvalue())
        self.assertNotIn(self.sub['Endpoint'],buf.getvalue())

    def test_other_protocol(self):
        self.attrs['SubscriptionsConfirmed']='1'
        self.sub['Protocol']='https'
        with self.assertRaises(RuntimeError):
            s.verify(self.session,True)

    def test_owner(self):
        self.attrs['Owner']='000000000000'
        with self.assertRaises(RuntimeError):
            s.verify(self.session)

    def test_no_send(self):
        with self.assertRaises(RuntimeError):
            s.run('publish',self.session)
