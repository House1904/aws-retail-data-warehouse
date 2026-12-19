import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import cloudwatch_dashboard as d


class DashboardTests(unittest.TestCase):
    def setUp(self):
        self.widgets = d.body()['widgets']
        self.graphs = [w['properties'] for w in self.widgets if w['type']=='metric']
        self.cw = Mock()

    def test_local(self):
        doc = d.plan()
        self.assertEqual(list(doc['Resources']),['Operations'])
        self.assertEqual(doc['Resources']['Operations']['Type'],'AWS::CloudWatch::Dashboard')
        self.assertEqual(len(self.widgets),10)
        self.assertEqual(len(self.graphs),8)

    def test_layout(self):
        cells = set()
        for w in self.widgets:
            self.assertTrue(0<=w['x']<w['x']+w['width']<=24)
            for x in range(w['x'],w['x']+w['width']):
                for y in range(w['y'],w['y']+w['height']):
                    self.assertNotIn((x,y),cells)
                    cells.add((x,y))

    def test_alarm_links(self):
        links = self.widgets[1]['properties']['alarms']
        self.assertEqual(len(links),10)
        self.assertEqual(set(links),{d.PREFIX+r['Properties']['AlarmName']
                         for r in d.alarms.template()['Resources'].values()})

    def test_match_alarm_metrics(self):
        plots = {tuple(line[:4]):graph for graph in self.graphs for line in graph['metrics']}
        for resource in d.alarms.template()['Resources'].values():
            p = resource['Properties']
            dim = p['Dimensions'][0]
            graph = plots[p['Namespace'],p['MetricName'],dim['Name'],dim['Value']]
            self.assertEqual(graph['stat'],p['Statistic'])
            self.assertEqual(graph['period'],p['Period'])
            self.assertEqual(graph['annotations']['horizontal'][0]['value'],p['Threshold'])

    def test_region(self):
        self.assertEqual(d.body()['start'],'-PT24H')
        for graph in self.graphs:
            self.assertEqual(graph['region'],'ap-southeast-1')
            for metric in graph['metrics']:
                self.assertIn(metric[0],('AWS/States','AWS/SQS','AWS/Lambda'))

    def test_collision(self):
        self.cw.list_dashboards.side_effect=[dict(NextToken='more'),
            dict(DashboardEntries=[dict(DashboardName=d.NAME)])]
        with self.assertRaises(RuntimeError):
            d.available(self.cw)

    def test_preview(self):
        session=Mock()
        session.client.return_value.list_dashboards.return_value={}
        with patch.object(d.alarms,'run') as alarm,patch.object(d.alarms.baseline.access.a,'snapshot',return_value=5):
            d.run('preview',session)
            alarm.assert_called_once_with('verify',session)
        self.assertEqual([c[0] for c in session.client.return_value.method_calls],['list_dashboards'])

    def test_verify(self):
        session=Mock()
        cf=session.client.return_value
        cf.describe_stacks.return_value=dict(Stacks=[dict(StackStatus='CREATE_COMPLETE')])
        cf.get_template.return_value=dict(TemplateBody=d.template())
        cf.describe_stack_resource.return_value=dict(StackResourceDetail=dict(
            PhysicalResourceId=d.NAME,ResourceType='AWS::CloudWatch::Dashboard'))
        live=dict(DashboardName=d.NAME,DashboardBody=json.dumps(d.body(),indent=2))
        self.cw.get_dashboard.return_value=live
        d.verify(session,self.cw,d.template())
        live['DashboardBody']='{}'
        with self.assertRaises(RuntimeError):
            d.verify(session,self.cw,d.template())

    def test_no_apply(self):
        with self.assertRaises(RuntimeError):
            d.run('apply')
