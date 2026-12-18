import json
import unittest
from unittest.mock import Mock,patch
from infrastructure import workflow_commit as w, build_commit as b


class CommitWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.doc=b.generate()
        self.res=self.doc['Resources']
        self.s=json.loads(self.res['Workflow']['Properties']['DefinitionString'])['States']

    def test_template(self):
        self.assertEqual(json.loads(b.render()),json.loads(b.PATH.read_text()))
        prev=b.stage.generate()['Resources']
        self.assertEqual({k for k in prev if prev[k]!=self.res[k]}, {'Workflow','Reader'})
        self.assertEqual(len(self.res),len(prev))

    def test_reader(self):
        from test_auto_stage import StageTests,stage_b004
        for name in (b.NAME,b.stage.NAME):
            fx=StageTests()
            fx.setUp()
            exec(self.res['Reader']['Properties']['Code']['ZipFile'],fx.ns)
            fx.fixture()
            fx.event['execution']=name
            fx.files.update(dict(stage_b004.manifests(fx.report).values()))
            self.assertEqual(fx.stage()['intent'],'verify')
            self.assertFalse(fx.puts)

    def test_quarantine(self):
        route=self.s['CheckDataQuality']['Choices']
        self.assertEqual(route[1]['Next'],'Quarantined')
        self.assertEqual(route[0]['Next'],'PrepareStage')
        self.assertEqual(self.s['PrepareStage']['Next'],'CheckStageIntent')

    def test_gates(self):
        s=self.s
        self.assertEqual(s['CheckStageIntent']['Default'],'InvalidCommitIntent')
        self.assertEqual(s['VerifyOnly']['Result'],'verify')
        self.assertEqual(s['CommitAllowed']['Result'],'commit')
        self.assertEqual(s['StageComplete']['Next'],'SubmitCommit')
        self.assertEqual(s['CheckStage']['Default'],'StageFailed')
        self.assertIn(b.SHA,json.dumps(s['CheckStageIntent']))
        self.assertIn('VALIDATED',json.dumps(s['CheckStageIntent']))

    def test_sql(self):
        p=self.s['SubmitCommit']['Parameters']
        self.assertEqual(p['Sql'],'CALL ws_etl.sp_commit_v1(:batch, :run_id, :sha, :intent)')
        self.assertEqual([v['Value.$'] for v in p['Parameters']],
                         ['$.stagePlan.batch','$.stagePlan.run','$.stagePlan.sha','$.commitIntent'])
        self.assertNotEqual(p['ClientToken.$'],self.s['SubmitStage']['Parameters']['ClientToken.$'])

    def test_routes(self):
        for state in self.s.values():
            for key in ('Next','Default'):
                if key in state:
                    self.assertIn(state[key],self.s)
            for c in state.get('Choices',[]):
                self.assertIn(c['Next'],self.s)
        self.assertEqual(self.s['CommitSqlError']['CausePath'],'$.commitResult.Error')
        self.assertEqual(self.s['CheckCommit']['Default'],'CommitFailed')

    def test_not_deployed(self):
        session=Mock()
        with patch.object(w,'review',return_value=False),self.assertRaises(RuntimeError):
            w.run(session,'start')
        session.client.return_value.start_execution.assert_not_called()

    def test_status(self):
        sf=Mock()
        out=dict(stagePlan=dict(batch='B004',run=b.RUN,sha=b.SHA,intent='verify'),commitIntent='verify')
        for prefix,key,state in [('stage','staging','STAGE_VERIFIED'),('commit','warehouse','WAREHOUSE_CONFIRMED')]:
            out[key]=dict(state=state,intent='verify',batch='B004',run=b.RUN,statement_id=prefix)
            out[prefix+'Query']=dict(id=prefix)
            out[prefix+'Result']=dict(Id=prefix,Status='FINISHED')
        with patch('builtins.print'):
            sf.describe_execution.return_value=dict(status='SUCCEEDED',output=json.dumps(out))
            self.assertTrue(w.status(sf))
            out['commitIntent']='commit'
            sf.describe_execution.return_value=dict(status='SUCCEEDED',output=json.dumps(out))
            with self.assertRaises(RuntimeError):
                w.status(sf)

    def test_running(self):
        sf=Mock()
        sf.describe_execution.return_value=dict(status='RUNNING')
        with patch('builtins.print'):
            self.assertFalse(w.status(sf))
