import unittest
from unittest.mock import patch, MagicMock
from redshift import warehouse_b004 as w


def records():
    return [[dict(stringValue=k),dict(longValue=v)] for k,v in w.metrics()[0].items()]


class WarehouseB004Tests(unittest.TestCase):
    def test_probe(self):
        sql=w.plan()
        self.assertEqual(len(sql),18)
        for q in sql:
            self.assertTrue(q.startswith(('SELECT ', 'CREATE TEMP TABLE ws','UPDATE ws84_', 'INSERT INTO ws')))
        for t in w.REASONS:
            self.assertIn('ws84_'+t,sql[-1])
            self.assertTrue(any(q.startswith(f'INSERT INTO ws84_{t} ({t}_key,') for q in sql))
            self.assertNotIn('dim_'+t+'.',' '.join(sql[7:]))

    def test_apply(self):
        sql=w.plan(False)
        self.assertEqual(len(sql),16)
        self.assertTrue(sql[0].startswith('LOCK TABLE audit.batch_commit'))
        self.assertEqual(sql[3:5],[w.stage.guard(True),w.prior.guard()])
        self.assertIn(w.metrics()[1],sql[-2])
        self.assertTrue(sql[-1].startswith('INSERT INTO audit.batch_commit'))
        self.assertIn(w.SHA,sql[-1])
        for op in ('UPDATE','INSERT INTO'):
            self.assertEqual(sorted(q.split('dw.')[1].split()[0] for q in sql if q.startswith(op+' dw.')),
                             sorted('dim_'+t for t in w.REASONS))
        self.assertNotIn('SELECT -1,',' '.join(sql))

    @patch.object(w.base,'query',return_value=[])
    def test_missing_base(self,query):
        api=MagicMock()
        with self.assertRaises(RuntimeError):
            w.run('apply',api,{})
        api.batch_execute_statement.assert_not_called()

    @patch.object(w.base,'query')
    def test_conflicting_digest(self,query):
        query.return_value=[[dict(value=v) for v in row] for row in [
            ['B001',w.base.SHA,1,176124,'2019-01-01'],['B002',w.r.APPROVED['B002'],2,41773,'2023-01-01'],
            ['B003','0'*64,3,42248,'2024-01-01']]]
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
        out.assert_called_with('WAREHOUSE_B004_OK')

    @patch.object(w,'committed',return_value=False)
    def test_verify_before_load(self,committed):
        api=MagicMock()
        with self.assertRaises(RuntimeError):
            w.run('verify',api,{})
        api.batch_execute_statement.assert_not_called()

    def test_scd_guards(self):
        for name in ('employee_history','product_new','customer_current','sales_linked','visits_linked','cents'):
            rows=records()
            for k,v in rows:
                if k['stringValue']==name:
                    v['longValue']-=1
            with self.assertRaisesRegex(RuntimeError,name):
                w.validate(rows)

    @patch.object(w.base,'query')
    def test_audit_sequence(self,query):
        rows=[[dict(value=v) for v in row] for row in [
            ['B001',w.base.SHA,1,176124,'2019-01-01'],['B002',w.r.APPROVED['B002'],2,41773,'2023-01-01'],
            ['B003',w.prior.SHA,3,42248,'2024-01-01'],['B004',w.SHA,4,3,'2025-01-01']]]
        query.return_value=rows[:3]
        self.assertFalse(w.committed(None,{}))
        query.return_value=rows
        self.assertTrue(w.committed(None,{}))
        query.return_value=rows+[rows[-1]]
        with self.assertRaises(RuntimeError):
            w.committed(None,{})
