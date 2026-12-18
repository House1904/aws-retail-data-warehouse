import unittest
from unittest.mock import Mock,patch
from infrastructure import auto_commit as a
from redshift import warehouse_commit as w

USER='IAMR:ws-retail-workflow-WorkflowRole-ABC'


class WarehouseCommitTests(unittest.TestCase):
    def test_bounded(self):
        groups=w.groups(USER)
        self.assertEqual(list(map(len,groups)),[17,10])
        for group in groups:
            self.assertLess(sum(len(q.encode()) for q in group),95000)
            self.assertLess(max(len(q.encode()) for q in group),60000)

    def test_permissions(self):
        sql=sum(w.groups(USER),[])
        self.assertEqual([q for q in sql if USER in q],[f'GRANT EXECUTE ON PROCEDURE {w.SIGNATURE} TO "{USER}"'])
        self.assertEqual(sum(q.startswith('REVOKE EXECUTE') for q in sql),5)
        self.assertEqual(sum('SECURITY DEFINER' in q for q in sql),1)
        self.assertEqual([q for q in sql if q.startswith('GRANT UPDATE')],
                         ['GRANT UPDATE ON TABLE dw.dim_customer, dw.dim_employee, dw.dim_product TO '+w.OWNER])
        self.assertNotIn('GRANT ALL',str(sql))
        self.assertNotIn('GRANT INSERT ON TABLE stg',str(sql))

    def test_reject_user(self):
        for user in ('wsadmin',USER+"'",USER+';'):
            with self.assertRaises(RuntimeError):
                w.groups(user)

    def test_replay_before_writes(self):
        sql=w.entry()
        self.assertLess(sql.index('LOCK TABLE'),sql.index('FROM audit'))
        self.assertLess(sql.index('RETURN;'),sql.index('FROM ws_etl.stage_receipt'))
        self.assertLess(sql.index("p_intent <> 'commit'"),sql.index('CALL '))
        self.assertIn('v_seq > v_commits+1',sql)
        self.assertIn('run_id=p_run AND manifest_sha256=p_sha AND source_rows=v_rows',sql)
        self.assertIn('Missing or duplicate receipt',sql)

    def test_fixed_batches(self):
        sql=w.entry()
        self.assertNotIn('B005',sql)
        self.assertEqual(sql.count('CALL ws_etl.'),4)
        for b,name in w.NAMES.items():
            self.assertIn('CALL ws_etl.'+name+'()',sql)
            self.assertEqual(sql.count(w.EXPECTED[b][0]),2)

    def test_helpers(self):
        for b in w.MODULES:
            sql=w.helper(b)
            self.assertEqual(sql.count('INSERT INTO audit.batch_commit'),1)
            self.assertEqual(sql.count('CREATE TEMP TABLE #wc15_'),sql.count('DROP TABLE #wc15_'))
            self.assertNotIn('LOCK TABLE',sql)
            self.assertNotIn('COMMIT;',sql)
            self.assertNotIn('EXECUTE ',sql)
            self.assertIn(w.MODULES[b].plan(False)[-1],sql)
            self.assertIn('ws_dim_guard',w.MODULES[b].plan(False)[1])
            self.assertNotIn('ws_dim_guard',sql)

    def test_guard_bad_dml(self):
        sql=w.first.plan(False)
        for extra in ['INSERT INTO stg.customer SELECT 1','TRUNCATE dw.fact_sales','COMMIT']:
            with patch.object(w.first,'plan',return_value=sql[:-1]+[extra,sql[-1]]):
                with self.assertRaises(RuntimeError):
                    w.helper('B001')

    def test_verify_only(self):
        sql=a.replay(USER)
        self.assertIn(USER,sql[0])
        self.assertEqual(len(sql),5)
        self.assertTrue(all(q.endswith("'verify')") for q in sql[1:]))

    def catalog(self,n,damage=False):
        rows=[]
        for name,body in list(w.bodies().items())[:n]:
            rows.append([dict(stringValue=name),dict(stringValue=body+('!' if damage else '')),
                         dict(booleanValue=name==w.ENTRY),dict(stringValue=w.OWNER),
                         dict(longValue=4 if name==w.ENTRY else 0)])
        with patch.object(a.access,'read',side_effect=[rows,[[dict(booleanValue=False)]],[[dict(stringValue=w.OWNER)]]]):
            return a.catalog(Mock(),{})

    def test_known_groups(self):
        self.assertEqual(self.catalog(2),1)
        self.assertEqual(self.catalog(5),2)

    def test_conflict(self):
        for n in (0,1,3,4):
            with self.assertRaises(RuntimeError):
                self.catalog(n)
        with self.assertRaises(RuntimeError):
            self.catalog(5,True)

    def test_preview_read_only(self):
        session=Mock()
        with patch.object(a.auto_stage,'run'),patch.object(a.access.p,'targets',return_value={a.access.p.MAIN:USER}),patch.object(a.db,'connection'),patch.object(a,'catalog',return_value=0),patch('builtins.print'):
            a.run('preview',session)
            session.client.return_value.batch_execute_statement.assert_not_called()

    def test_resume(self):
        with patch.object(a.auto_stage,'run'),patch.object(a.access.p,'targets',return_value={a.access.p.MAIN:USER}),patch.object(a.db,'connection'),patch.object(a,'catalog',side_effect=[1,2]),patch.object(a,'submit') as submit,patch.object(a.dispatch_preflight,'check'),patch('builtins.print'):
            a.run('install',Mock())
            submit.assert_called_once()
            self.assertEqual(submit.call_args.args[2],w.groups(USER)[1])
