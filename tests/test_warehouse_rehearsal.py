import unittest
from unittest.mock import Mock,patch
from redshift import warehouse_rehearsal as w


class WarehouseRehearsalTests(unittest.TestCase):
    def test_sequence(self):
        plan=w.plan()
        self.assertEqual(list(map(len,plan.values())),[26,35,18,18,18,1,1])
        self.assertNotIn('B005',str(plan))
        for b in w.MODULES:
            self.assertTrue(plan[b][-1].startswith('INSERT INTO '+w.AUDIT))
            self.assertEqual(sum(' FROM stg.' in q for q in plan[b]),len(w.COUNTS[b]))
            self.assertIn(w.EXPECTED[b][0],plan[b][-1])

    def test_temp_only(self):
        for group in w.plan().values():
            for sql in group:
                self.assertNotRegex(sql,r'\b(dw|audit)\.')
                if not sql.startswith('SELECT'):
                    self.assertRegex(sql,r'^(CREATE TEMP TABLE|INSERT INTO|UPDATE) #wh15_')
        self.assertIn('UPDATE #wh15_dw_dim_product',str(w.plan()['B004']))

    def test_scd2_update_references(self):
        queries = w.plan()['B004']
        for index, name in [(9,'customer'),(12,'product'),(15,'employee')]:
            q = queries[index-1]
            target = '#wh15_dw_dim_'+name
            self.assertTrue(q.startswith('UPDATE '+target+' SET '))
            self.assertIn(f'{target}.{name}_id=s.{name}_id',q)
            self.assertIn(target+'.is_current',q)
            for column in w.first.dim.TYPE2[name].split():
                self.assertIn(f'{target}.{column}<>s.{column}',q)
            self.assertNotRegex(q,r'\bdim_\w+\.')

    def test_unmapped_reference_rejected(self):
        with self.assertRaisesRegex(RuntimeError,'Unmapped'):
            w.validate(['UPDATE #wh15_dw_dim_customer SET is_current=FALSE WHERE dim_customer.is_current'])

    def test_rewrite_preserves_literals_and_source(self):
        sql = "UPDATE dw.dim_product SET product_name='dim_product.price' FROM stg.product s WHERE dim_product.price<>s.price"
        actual = w.rewrite(sql,'B004')
        w.validate([actual])
        self.assertIn("product_name='dim_product.price'",actual)
        self.assertIn("FROM #wh15_stg_product s WHERE #wh15_dw_dim_product.price<>s.price",actual)

    def test_block_unsafe(self):
        for q in ['UPDATE stg.customer SET age=0','INSERT INTO audit.batch_commit SELECT 1',
                  'CREATE TABLE #wh15_bad (id int)','SELECT 1; DROP TABLE y',
                  'LOCK TABLE stg.product','SELECT * FROM stg.product']:
            with self.assertRaises(RuntimeError):
                w.validate([q])

    def test_preview(self):
        session=Mock()
        with patch('builtins.print'):
            w.run('preview',session)
        session.client.assert_not_called()
        with self.assertRaises(RuntimeError):
            w.run('apply',session)

    def test_session(self):
        api=Mock()
        api.batch_execute_statement.return_value={'Id':'id','SessionId':'one'}
        with patch.object(w.db,'wait'),patch('builtins.print'):
            w.rehearse(api,{'Database':'retail'},dict(setup=['a'],B001=['b']))
        args=api.batch_execute_statement.call_args.kwargs
        self.assertEqual(args['SessionId'],'one')
        self.assertNotIn('Database',args)

    def test_missing_session(self):
        api=Mock()
        api.batch_execute_statement.return_value={'Id':'id'}
        with patch.object(w.db,'wait'),self.assertRaises(RuntimeError):
            w.rehearse(api,{},dict(setup=['a'],B001=['b']))
        self.assertEqual(api.batch_execute_statement.call_count,1)

    def test_audit(self):
        rows=[[{'stringValue':b},{'stringValue':w.EXPECTED[b][0]},
               {'longValue':i},{'longValue':sum(w.COUNTS[b].values())}]
              for i,b in enumerate(w.MODULES,1)]
        with patch('builtins.print'):
            w.audit(rows)
        for invalid in [rows[::-1],rows[:-1],rows+rows[:1]]:
            with self.assertRaises(RuntimeError):
                w.audit(invalid)

    def test_failed_preflight(self):
        session=Mock()
        with patch.object(w.auto_stage,'run',side_effect=RuntimeError),patch('builtins.print'),self.assertRaises(RuntimeError):
            w.run('probe',session)
        session.client.assert_not_called()
