import json
import unittest
from unittest.mock import patch, MagicMock
from redshift import stage_b004 as s


class StageB004Tests(unittest.TestCase):
    def setUp(self):
        run='aabbccdd-1234-1234-abcd-0123456789ab'
        self.report=dict(run=run,batch_id='B004',files=[
            dict(table=t,rows=n,bytes=100,key=f'tables/{t}/batch_partition=B004/run={run}/part-00000.parquet')
            for t,n in s.etl.COUNTS.items()])
        self.plan=s.manifests(self.report)
        self.api=MagicMock()

    def test_exact_paths(self):
        self.assertEqual(len(self.plan),3)
        for t,(key,body) in self.plan.items():
            self.assertIn('tables/_copy/B004/'+self.report['run']+'/',key)
            entry,=json.loads(body)['entries']
            self.assertTrue(entry['mandatory'])
            self.assertIn('/'+t+'/batch_partition=B004/',entry['url'])
            self.assertEqual(entry['meta']['content_length'],100)

    def test_wrong_batch(self):
        self.report['batch_id']='B001'
        with self.assertRaises(RuntimeError):
            s.manifests(self.report)

    def test_extra_file(self):
        self.report['files'].append(self.report['files'][0])
        with self.assertRaises(RuntimeError):
            s.manifests(self.report)

    def test_bad_path(self):
        self.report['files'][0]['key']='other'
        with self.assertRaises(RuntimeError):
            s.manifests(self.report)

    def test_guarded_copy(self):
        sql=s.statements(self.plan)
        self.assertEqual(len(sql),7)
        self.assertTrue(sql[0].startswith('LOCK TABLE audit.batch_commit'))
        self.assertEqual(sql[2],s.guard(False))
        self.assertEqual(sql[-1],s.guard(True))
        self.assertEqual(sum(q.startswith('COPY stg.') for q in sql),3)
        self.assertNotRegex(' '.join(sql),r'TRUNCATE|DELETE|UPDATE|INSERT INTO audit|dw\.')

    @patch.object(s,'measure')
    def test_partial(self,measure):
        measure.return_value=dict(s.metrics(False)[0],customer=1)
        with self.assertRaises(RuntimeError):
            s.load('apply',self.api,{},None,self.plan)
        self.api.batch_execute_statement.assert_not_called()

    @patch('builtins.print')
    @patch.object(s,'measure')
    def test_repeat(self,measure,output):
        measure.return_value=s.metrics(True)[0]
        s.load('apply',self.api,{},None,self.plan)
        self.api.batch_execute_statement.assert_not_called()

    @patch.object(s,'measure')
    def test_verify_empty(self,measure):
        measure.return_value=s.metrics(False)[0]
        with self.assertRaises(RuntimeError):
            s.load('verify',self.api,{},None,self.plan)
        self.api.batch_execute_statement.assert_not_called()

    @patch('builtins.print')
    @patch.object(s.wh.db,'wait')
    @patch.object(s,'publish')
    @patch.object(s,'measure')
    def test_initial(self,measure,publish,wait,output):
        measure.side_effect=[s.metrics(False)[0],s.metrics(True)[0]]
        s.load('apply',self.api,{},None,self.plan)
        publish.assert_called_once()
        self.api.batch_execute_statement.assert_called_once()
        wait.assert_called_once()

    def test_wrong_execution_run(self):
        session=MagicMock(region_name=s.r.REGION)
        client=session.client.return_value
        client.get_caller_identity.return_value={'Account':s.r.ACCOUNT}
        client.describe_execution.return_value=dict(status='SUCCEEDED',output=json.dumps(
            {'etl':{'run':self.report['run']}}))
        row=s.r.seed()
        row.update(committed=3,rev=3)
        row['batches']['B002']=dict(state='COMMITTED',sha256=s.prior.SHA)
        row['batches']['B003']=dict(state='COMMITTED',sha256=s.third.SHA)
        with patch.object(s.r,'paused'),patch.object(s.r,'read',side_effect=[None,row]):
            with self.assertRaisesRegex(RuntimeError,'Wrong B004 run'):
                s.prepare(session,'11111111-1111-1111-1111-111111111111')
        client.get_object.assert_not_called()

    def test_history(self):
        before,_=s.metrics(False)
        after,_=s.metrics(True)
        for m,n in [(before,260145),(after,260148)]:
            self.assertEqual(sum(m['total_'+t] for t in s.wh.SRC),n)
            self.assertEqual(m['audit_total'],3)
            self.assertEqual((m['units'],m['cents']),(129270,802870630))
        self.assertEqual({k for k in before if before[k]!=after[k]},
                         set(s.TABLES)|{'total_'+t for t in s.TABLES})

    def test_changed_snapshot(self):
        current=dict(s.metrics(True)[0],product=0)
        with patch.object(s,'measure',return_value=current), patch.object(s,'publish') as publish:
            with self.assertRaises(RuntimeError):
                s.load('apply',self.api,{},None,self.plan)
            publish.assert_not_called()
            self.api.batch_execute_statement.assert_not_called()
