import hashlib
import io
import json
import unittest
from unittest.mock import Mock, patch

from infrastructure import auto_stage as a, build_staging as b
from redshift import stage_procedure as sp, stage_b004

ARN = 'arn:aws:iam::472158500761:role/ws-retail-redshift-CopyRole-ABC'
USER = 'IAMR:ws-retail-workflow-WorkflowRole-AbC'


class StageTests(unittest.TestCase):
    def setUp(self):
        self.doc = b.generate()
        self.res = self.doc['Resources']
        self.ns = {}
        exec(self.res['Reader']['Properties']['Code']['ZipFile'], self.ns)
        self.states = json.loads(self.res['Workflow']['Properties']['DefinitionString'])['States']
        self.files = {}
        self.puts = []

    def fixture(self,batch='B004'):
        run = b.base.COPY_RUN
        sha, counts = b.EXPECTED[batch]
        files = []
        for table,n in counts.items():
            key=f'tables/{table}/batch_partition={batch}/run={run}/part-00000.parquet'
            blob=b'PAR1'+table.encode()+b'PAR1'
            self.files[key]=blob
            files.append(dict(key=key,table=table,rows=n,bytes=len(blob),sha256=hashlib.sha256(blob).hexdigest()))
        self.key=f'reports/{batch}/{run}.json'
        self.report=dict(run=run,state='VALIDATED',files=files,errors=[],sha256=sha,rows=sum(counts.values()),
                         manifest_version='ver',batch_id=batch)
        self.files[self.key]=json.dumps(self.report).encode()
        self.event=dict(run=run,execution='normal',validation=dict(
            batch_id=batch,manifest_sha256=sha,manifest_version='ver',source_rows=sum(counts.values()),
            state='VALIDATED',file_count=len(files),csv_versions={f'{batch}/{k}.csv':'id' for k in counts}))

    def list_objects_v2(self,Bucket,Prefix,MaxKeys):
        return {'Contents':[{'Key':self.key}]} if 'validated' in Bucket else {}

    def get_object(self,Bucket,Key):
        return {'Body':io.BytesIO(self.files[Key])}

    def put_object(self,Bucket,Key,Body,ContentType,IfNoneMatch):
        self.assertEqual(IfNoneMatch,'*')
        if Key in self.files:
            exc=RuntimeError()
            exc.response={'ResponseMetadata':{'HTTPStatusCode':412}}
            raise exc
        self.puts.append(Key)
        self.files[Key]=Body

    def stage(self):
        return self.ns['prepare_stage'](self.event,self,sp.ACCOUNT,b.EXPECTED)

    def test_template(self):
        self.assertEqual(self.doc,json.loads(b.PATH.read_text()))
        self.assertLess(len(b.PATH.read_bytes()),51200)
        old = b.base.generate()['Resources']
        self.assertEqual({k for k in self.res if self.res[k]!=old[k]}, {'ReaderRole','Reader','Workflow'})

    def test_conditional_writes(self):
        grants=self.res['ReaderRole']['Properties']['Policies'][0]['PolicyDocument']['Statement']
        writes=[s for s in grants if s['Action']=='s3:PutObject']
        self.assertEqual(len(writes),1)
        self.assertEqual(writes[0]['Condition']['StringEquals']['s3:if-none-match'],'*')
        self.assertTrue(all('/tables/_copy/B00' in s['Fn::Sub'] for s in writes[0]['Resource']))

    def test_all_batches(self):
        for batch,n in zip(b.COUNTS,[11,5,5,3]):
            self.fixture(batch)
            plan=self.stage()
            self.assertEqual(len(plan['hashes']),64*n)
            self.assertEqual(plan,self.stage())
        self.assertEqual(len(self.puts),24)

    def test_replay(self):
        self.fixture()
        self.event['execution']=b.NAME
        old=stage_b004.manifests(self.report)
        self.files.update(dict(old.values()))
        result=self.stage()
        self.assertEqual(result['intent'],'verify')
        self.assertEqual(self.puts,[])
        self.assertEqual(result['hashes'],''.join(hashlib.sha256(old[t][1]).hexdigest() for t in sorted(old)))

    def test_conflict(self):
        self.fixture()
        self.stage()
        self.files[self.puts[0]]=b'other'
        with self.assertRaises(ValueError):
            self.stage()

    def test_bad_object(self):
        self.fixture()
        self.files[self.report['files'][-1]['key']]=b'PAR1badPAR1'
        with self.assertRaises(ValueError):
            self.stage()
        self.assertFalse(self.puts)

    def test_bad_hash(self):
        self.fixture()
        self.event['validation']['manifest_sha256']='a'*64
        with self.assertRaises(ValueError):
            self.stage()

    def test_wrong_run(self):
        self.fixture()
        self.report['run']="x' --"
        with self.assertRaises(ValueError):
            self.ns['stage_plan'](self.report,b.EXPECTED,sp.ACCOUNT)

    def test_no_quarantine(self):
        self.fixture()
        self.event['validation']['batch_id']='B005'
        with self.assertRaises(ValueError):
            self.stage()
        self.assertFalse(self.puts)
        routes=self.states['CheckDataQuality']['Choices']
        self.assertEqual([r['Next'] for r in routes],['PrepareStage','Quarantined'])

    def test_state_links(self):
        for state in self.states.values():
            for route in [state]+state.get('Catch',[])+state.get('Choices',[]):
                for k in ('Next','Default'):
                    if k in route:
                        self.assertIn(route[k],self.states)
        self.assertEqual(self.states['CheckStage']['Default'],'StageFailed')
        self.assertEqual(self.states['StageComplete']['Next'],'ETLPassed')

    def test_least_privilege(self):
        ddl=sp.install(USER,ARN)
        self.assertEqual([s for s in ddl if USER in s],[f'GRANT EXECUTE ON PROCEDURE {sp.SIGNATURE} TO "{USER}"'])
        self.assertIn('SECURITY DEFINER SET search_path = pg_catalog',' '.join(ddl))
        self.assertIn('PASSWORD DISABLE',ddl[0])
        self.assertNotIn('GRANT ALL',' '.join(ddl))
        self.assertIn('OWNER TO '+sp.OWNER,ddl[-2])

    def test_fail_closed(self):
        sql=sp.body(ARN)
        self.assertEqual(sql.count("EXECUTE 'COPY stg."),24)
        self.assertLess(sql.index('Replay needs commit'),sql.index('RETURN;'))
        self.assertLess(sql.index('RETURN;'),sql.index("EXECUTE 'COPY"))
        self.assertIn('Receipt mismatch',sql)
        self.assertNotIn('B005',sql)
        self.assertNotIn('TRUNCATE',sql)
        self.assertNotIn('INSERT INTO audit',sql)
        self.assertNotIn('dw.',sql)
        self.assertLess(len(sql.encode()),60000)

    def test_existing_copy(self):
        ddl = sp.install(USER,ARN,existing_copy=True)
        self.assertFalse(any('GRANT ASSUMEROLE' in q or 'REVOKE ASSUMEROLE' in q for q in ddl))
        self.assertIn(sp.copy_check(ARN),ddl[8])
        self.assertIn('THEN 1 ELSE 0 END',ddl[8])
        self.assertTrue(ddl[11].startswith('CREATE PROCEDURE'))
        self.assertIn('GRANT ASSUMEROLE',sp.install(USER,ARN)[8])
        self.assertEqual(ddl[8:],sp.install(USER,ARN)[9:])

    def test_owner_copy_gate(self):
        for allowed in (False,True):
            rows = [[{'stringValue':sp.body(ARN)}, {'booleanValue':True}, {'stringValue':sp.OWNER}]]
            results = [rows, [[{'booleanValue':False}]], [[{'longValue':1}]], [[{'stringValue':sp.OWNER}]], [[{'booleanValue':allowed}]]]
            with patch.object(a.ci.access,'read',side_effect=results), patch('builtins.print'):
                if allowed:
                    self.assertTrue(a.installed(Mock(),{},ARN))
                else:
                    with self.assertRaisesRegex(RuntimeError,'lacks COPY'):
                        a.installed(Mock(),{},ARN)

    def test_copy_option_scope(self):
        with self.assertRaises(RuntimeError):
            a.run(Mock(),'start',existing_copy=True)

    def test_mutex_scope(self):
        sql=sp.body(ARN)
        self.assertEqual(sql.count('LOCK TABLE'),1)
        self.assertLess(sql.index(sp.NEW_LOCK),sql.index('SELECT COUNT'))
        ddl=sp.repair(USER,ARN)
        self.assertEqual(ddl[:2],sp.mutex_ddl())
        self.assertIn('CREATE OR REPLACE PROCEDURE',ddl[2])
        self.assertIn('SECURITY DEFINER',ddl[2])
        self.assertEqual([s for s in ddl if s.startswith('GRANT')],[sp.install(USER,ARN)[-1]])
        self.assertNotIn('LOCK TABLE stg.',sql)

    def test_migration_guard(self):
        old=sp.body(ARN).replace(sp.NEW_LOCK,sp.OLD_LOCK)
        for body,review in [(old,True),(old,False),(old+' changed',True)]:
            data=[[[{'stringValue':body},{'booleanValue':True},{'stringValue':sp.OWNER}]],
                  [[{'booleanValue':False}]],[[{'longValue':1}]],[],[[{'booleanValue':True}]]]
            with patch.object(a.ci.access,'read',side_effect=data), patch('builtins.print'):
                if review and body==old:
                    self.assertEqual(a.installed(Mock(),{},ARN,review=True),'LEGACY')
                else:
                    with self.assertRaises(RuntimeError):
                        a.installed(Mock(),{},ARN,review=review)

    def test_replay_token(self):
        self.assertEqual(b.NAME,'stage-replay-b004-v2')
        self.assertIn('stage-v2-{}',self.states['SubmitStage']['Parameters']['ClientToken.$'])
        self.assertNotIn('stage-v2-{}',json.dumps(b.prior_stage()))

    def test_repair_preview(self):
        api=Mock()
        with patch.object(a,'prepare',return_value=(api,{},ARN,USER,False,{})), \
             patch.object(a,'installed',return_value='LEGACY'),patch('builtins.print'), \
             patch.object(a.ci.access,'read',return_value=[[{'longValue':0}]]):
            a.run(Mock(),'preview')
            with self.assertRaises(RuntimeError):
                a.run(Mock(),'install')
            api.batch_execute_statement.assert_not_called()

    def test_wrong_role(self):
        with self.assertRaises(RuntimeError):
            sp.install('wsadmin',ARN)
        with self.assertRaises(RuntimeError):
            sp.install(USER,ARN+"'")

    def test_preview_and_gates(self):
        sess=Mock()
        api=Mock()
        with patch.object(a,'prepare',return_value=(api,{},ARN,USER,False,{})), \
             patch.object(a,'installed',return_value=False), patch('builtins.print'), \
             patch.object(a.ci.base.history,'verify_storage'):
            a.run(sess,'preview')
            with self.assertRaises(RuntimeError):
                a.run(sess,'start')
            api.batch_execute_statement.assert_not_called()
            sess.client.return_value.start_execution.assert_not_called()

    def test_no_repair(self):
        with patch.object(a.ci.access,'read',side_effect=[[],[[{'booleanValue':False}]],[[{'longValue':0}]],[]]):
            with self.assertRaises(RuntimeError):
                a.installed(Mock(),{},ARN)

    def test_status(self):
        sf=Mock()
        out={'stagePlan':{'intent':'verify'},'staging':dict(state='STAGE_VERIFIED',batch='B004',
             run=b.base.COPY_RUN,statement_id='abc'),'stageResult':{'Status':'FINISHED'}}
        sf.describe_execution.return_value=dict(status='SUCCEEDED',output=json.dumps(out))
        with patch('builtins.print'):
            self.assertTrue(a.status(sf))
            out['stagePlan']['intent']='stage'
            sf.describe_execution.return_value['output']=json.dumps(out)
            with self.assertRaises(RuntimeError):
                a.status(sf)
