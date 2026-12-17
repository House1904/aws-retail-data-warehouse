import unittest
from unittest.mock import patch, MagicMock
from redshift import warehouse_b003 as w


def records():
    return [[dict(stringValue=k),dict(longValue=v)] for k,v in w.metrics()[0].items()]


class WarehouseB003Tests(unittest.TestCase):
    def test_probe(self):
        sql=w.plan()
        self.assertEqual(len(sql),18)
        self.assertNotRegex('\n'.join(sql),r'(?i)INSERT INTO (dw|audit|stg)\.|\b(UPDATE|DELETE|TRUNCATE|COPY)\b')
        for t in w.TARGETS:
            self.assertTrue(any(q.startswith('INSERT INTO ws710_'+t+'\n') or
                                q.startswith('INSERT INTO ws710_'+t+' ') for q in sql))
        self.assertIn('ws710_fact_sales',sql[-1])

    def test_apply(self):
        sql=w.plan(False)
        self.assertEqual(len(sql),14)
        self.assertTrue(sql[0].startswith('LOCK TABLE audit.batch_commit'))
        self.assertEqual(sql[3:5],[w.stage.guard(True),w.prior.guard()])
        self.assertEqual(sql[-2],w.guard())
        self.assertTrue(sql[-1].startswith('INSERT INTO audit.batch_commit'))
        self.assertIn(w.SHA,sql[-1])
        self.assertNotRegex('\n'.join(sql),r'ws710_|\b(UPDATE|TRUNCATE|COPY|DELETE)\b')
        self.assertEqual(sum(q.startswith('INSERT INTO dw.') for q in sql),5)

    @patch.object(w.base,'query',return_value=[])
    def test_missing_base(self,query):
        api=MagicMock()
        with self.assertRaises(RuntimeError):
            w.run('apply',api,{})
        api.batch_execute_statement.assert_not_called()

    @patch.object(w.base,'query')
    def test_conflicting_digest(self,query):
        query.return_value=[[dict(value=v) for v in row] for row in [
            ['B001',w.base.SHA,1,176124,'2019-01-01'],['B002','0'*64,2,41773,'2023-01-01']]]
        api=MagicMock()
        with self.assertRaises(RuntimeError):
            w.run('apply',api,{})
        api.batch_execute_statement.assert_not_called()

    @patch('builtins.print')
    @patch.object(w,'committed',return_value=True)
    @patch.object(w.base,'query',side_effect=lambda *args:records())
    def test_replay(self,query,committed,out):
        api=MagicMock()
        w.run('apply',api,{})
        api.batch_execute_statement.assert_not_called()
        out.assert_called_with('WAREHOUSE_B003_OK')

    @patch.object(w,'committed',return_value=False)
    def test_verify_before_load(self,committed):
        api=MagicMock()
        with self.assertRaises(RuntimeError):
            w.run('verify',api,{})
        api.batch_execute_statement.assert_not_called()

    def test_first_purchase(self):
        rows=records()
        for k,v in rows:
            if k['stringValue']=='new_customers_2024':
                v['longValue']=390
        with self.assertRaisesRegex(RuntimeError,'new_customers_2024'):
            w.validate(rows)

    @patch('builtins.print')
    @patch.object(w,'committed',return_value=False)
    @patch.object(w.base.db,'wait')
    def test_last_result(self,wait,committed,out):
        api=MagicMock()
        api.describe_statement.return_value={'SubStatements':[{'Id':'last'}]}
        api.get_statement_result.return_value={'Records':records()}
        w.run('probe',api,{})
        api.get_statement_result.assert_called_once_with(Id='last')
        out.assert_called_with('WAREHOUSE_B003_PROBE_OK')

    @patch.object(w.base,'query')
    def test_audit_sequence(self,query):
        rows=[[dict(value=v) for v in row] for row in [
            ['B001',w.base.SHA,1,176124,'2019-01-01'],['B002',w.prior.SHA,2,41773,'2023-01-01'],
            ['B003',w.SHA,3,42248,'2024-01-01']]]
        query.side_effect=[rows[:2],rows,rows[::2],rows+[rows[2]]]
        self.assertFalse(w.committed(None,{}))
        self.assertTrue(w.committed(None,{}))
        for _ in range(2):
            with self.assertRaises(RuntimeError):
                w.committed(None,{})

    def test_fact_batch(self):
        inserts=[s for s in w.plan(False) if s.startswith('INSERT INTO dw.fact_')]
        self.assertEqual(len(inserts),4)
        for stmt in inserts:
            self.assertIn("'B003'",stmt)
            self.assertNotIn("'B002'",stmt)

    def test_baselines(self):
        expected,_=w.metrics()
        self.assertEqual((expected['all_bills'],expected['all_units'],expected['all_cents']),
                         (21646,129270,802870630))
        self.assertEqual((expected['new_customers_2023'],expected['new_customers_2024']),(389,388))
