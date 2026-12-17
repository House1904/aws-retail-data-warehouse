import unittest
from unittest.mock import Mock, patch
from redshift import copy_probe as c

RUN = 'b2b0e8b2-c0c6-45be-a8e1-f5869daa4e40'


def report():
    return dict(run=RUN, batch_id='B004', manifest_version='v', files=[
        dict(table=t, rows=1, bytes=100, key=f'tables/{t}/batch_partition=B004/run={RUN}/part-00000.parquet')
        for t in c.TABLES])


class TempCopyTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.api = self.session.client.return_value
        self.api.describe_execution.return_value = {'status':'SUCCEEDED'}
        self.api.batch_execute_statement.return_value = {'Id':'sid'}
        for obj, name, value in [(c.dispatch_preflight, 'check', None), (c.db, 'connection', {}),
                                 (c.history, 'verify_storage', None), (c.db, 'wait', None),
                                 (c.workflow_call, 'status', None), (c.stage.etl, 'verify', report()),
                                 (c.stage.etl, 'fetch', (b'x', 'v')), (c.stage.etl, 'SHA', c.stage.digest(b'x'))]:
            ctx = patch.object(obj, name, value if name=='SHA' else Mock(return_value=value))
            ctx.start()
            self.addCleanup(ctx.stop)
        quiet = patch('builtins.print')
        quiet.start()
        self.addCleanup(quiet.stop)
        self.objects = {k:b for k,b in c.stage.manifests(report()).values()}
        ctx = patch.object(c.stage.etl, 'validated_bytes', side_effect=lambda s,k,n: self.objects[k])
        ctx.start()
        self.addCleanup(ctx.stop)

    def test_sql(self):
        sql = c.statements(report())
        self.assertEqual(len(sql), 10)
        self.assertNotIn('AUTO', ' '.join(sql))
        for t, index in zip(c.TABLES, [1,4,7]):
            self.assertTrue(sql[index].startswith('CREATE TEMP TABLE ws_copy_'+t+' ('))
            self.assertTrue(sql[index+1].startswith('COPY ws_copy_'+t+' FROM '))
            self.assertIn('FORMAT AS PARQUET MANIFEST', sql[index+1])
            self.assertTrue(sql[index+2].startswith('INSERT INTO ws_copy_guard'))
            for col in c.db.plan(c.db.DDL.read_text())[1]['stg.'+t]:
                self.assertIn(f'src.{col}=tmp.{col}', sql[index+2])

    def test_bad_path(self):
        r = report()
        r['files'][0]['key'] += "'"
        with self.assertRaises(RuntimeError):
            c.statements(r)

    def test_preview(self):
        c.run(self.session, 'preview', RUN)
        self.api.batch_execute_statement.assert_not_called()
        self.api.execute_statement.assert_not_called()

    def test_probe(self):
        c.run(self.session, 'probe', RUN)
        self.api.batch_execute_statement.assert_called_once_with(Sqls=c.statements(report()),
                                                                 StatementName='ws-temp-copy-b004')
        self.assertEqual(c.history.verify_storage.call_count, 2)

    def test_manifest_changed(self):
        self.objects[next(iter(self.objects))] = b'wrong'
        with self.assertRaises(RuntimeError):
            c.run(self.session, 'probe', RUN)
        self.api.batch_execute_statement.assert_not_called()

    def test_wrong_run(self):
        with self.assertRaises(RuntimeError):
            c.run(self.session, 'probe', 'a'+RUN[1:])
        self.api.batch_execute_statement.assert_not_called()

    def test_unfinished_call(self):
        self.api.describe_execution.return_value = {'status':'RUNNING'}
        with self.assertRaises(RuntimeError):
            c.run(self.session, 'probe', RUN)
        self.api.batch_execute_statement.assert_not_called()

    def test_no_apply(self):
        with self.assertRaises(RuntimeError):
            c.run(self.session, 'apply', RUN)
