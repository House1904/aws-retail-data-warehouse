import unittest
from unittest.mock import Mock, patch
from infrastructure import validated_replay as v


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.user = 'IAMR:ws-retail-workflow-WorkflowRole-Test'
        self.plan = dict(batch='B004',sha=v.SHA,run=v.RUN,intent='verify',hashes='a'*192)
        self.validation = dict(batch_id='B004',manifest_version=v.VERSION,manifest_sha256=v.SHA,
            source_rows=3,file_count=3,state='VALIDATED',
            csv_versions={'B004/'+t+'.csv':'version' for t in v.copy_probe.TABLES})
        self.quality = dict(state='VALIDATED',batch_id='B004',run=v.RUN,rows=3,file_count=3,
            error_count=0,report_bucket=v.ETL.VALID,report_key=f'reports/B004/{v.RUN}.json')

    def test_sql(self):
        sql = v.statements(self.user,self.plan)
        self.assertEqual(len(sql),4)
        self.assertIn(self.user,sql[0])
        self.assertIn('sp_access_probe',sql[1])
        self.assertIn('sp_stage_v1',sql[2])
        self.assertIn('sp_commit_v1',sql[3])
        self.assertTrue(all(s.endswith(",'verify')") for s in sql[2:]))

    def test_bad_inputs(self):
        for key,val in [('batch','B005'),('sha','a'*64),('run','other'),('hashes',"'"*192),
                        ('intent','stage'),('intent','commit')]:
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                v.statements(self.user,dict(self.plan,**{key:val}))

    def test_identity(self):
        with self.assertRaises(RuntimeError):
            v.statements('wsadmin',self.plan)

    def test_reader_replay(self):
        with patch.object(v,'invoke',side_effect=[self.validation,self.quality,self.plan]) as call:
            v.validate(None,v.plan(),self.plan)
            self.assertEqual(call.call_count,3)
            self.assertEqual(call.call_args.args[-1]['execution'],'commit-replay-b004-v1')

    def test_write_plan_rejected(self):
        with patch.object(v,'invoke',side_effect=[self.validation,self.quality,dict(self.plan,intent='stage')]):
            with self.assertRaises(RuntimeError):
                v.validate(None,v.plan(),self.plan)

    def test_bad_version(self):
        with patch.object(v,'invoke',return_value=dict(self.validation,manifest_version='other')) as call:
            with self.assertRaises(RuntimeError):
                v.validate(None,v.plan(),self.plan)
            self.assertEqual(call.call_count,1)

    def test_bad_quality(self):
        with patch.object(v,'invoke',side_effect=[self.validation,dict(self.quality,error_count=1)]) as call:
            with self.assertRaises(RuntimeError):
                v.validate(None,v.plan(),self.plan)
            self.assertEqual(call.call_count,2)

    def test_preview_no_sql_or_invocations(self):
        session = Mock()
        with patch.object(v.access,'run'), patch.object(v.access.a,'snapshot',return_value={
                'batches':{'B004':{'manifest_version':v.VERSION}}}), patch.object(v.perms,'identity',
                return_value=self.user), patch.object(v.db,'connection'), patch.object(v.stage.ci,'copy_role'),                 patch.object(v,'proof',return_value=self.plan):
            v.run('preview',session)
        self.assertEqual([c.args[0] for c in session.client.call_args_list],['stepfunctions','redshift-serverless'])

    def test_receipts(self):
        with patch.object(v.commit.history,'verify_storage'),patch.object(v.commit.access,'read',
                return_value=[[{'longValue':1}]]):
            with self.assertRaises(RuntimeError):
                v.storage(None,None)

    def test_no_apply(self):
        with self.assertRaises(RuntimeError):
            v.run('apply')
