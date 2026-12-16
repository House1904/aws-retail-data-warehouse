import unittest
from unittest.mock import patch, MagicMock
from redshift import warehouse_b001 as wh


def records():
    return [[{'stringValue':k},{'longValue':v}] for k,v in wh.metrics()[0].items()]


class WarehouseTests(unittest.TestCase):
    def test_temp_only(self):
        sql = wh.plan()
        self.assertLessEqual(len(sql),40)
        self.assertEqual(sum(q.startswith('CREATE TEMP TABLE ws66_') for q in sql),14)
        self.assertNotRegex('\n'.join(sql),r'(?i)dw\.|DISTSTYLE AUTO|\bold\b|ws_b001_guard|INSERT INTO (audit|stg)\.')
        self.assertTrue(sql[-1].startswith('SELECT'))

    def test_commit_last(self):
        sql = wh.plan(False)
        self.assertLessEqual(len(sql),40)
        self.assertTrue(sql[0].startswith('LOCK TABLE audit.batch_commit'))
        self.assertEqual(sum(q.startswith('INSERT INTO dw.') for q in sql),14)
        self.assertIn('existing_rows',sql[2])
        self.assertIn('audit_rows',sql[3])
        self.assertEqual(sql[-2],wh.guard())
        self.assertTrue(sql[-1].startswith('INSERT INTO audit.batch_commit'))
        self.assertIn(wh.SHA,sql[-1])
        self.assertNotRegex('\n'.join(sql),r'(?i)\b(UPDATE|TRUNCATE|DELETE|COPY)\b')

    @patch.object(wh,'query',return_value=[])
    def test_verify_missing(self,query):
        api = MagicMock()
        with self.assertRaisesRegex(RuntimeError,'not committed'):
            wh.run('verify',api,{})
        api.batch_execute_statement.assert_not_called()

    @patch.object(wh,'query',return_value=[[{'stringValue':'B001'},{'stringValue':'0'*64},
            {'longValue':1},{'longValue':176124},{'stringValue':'2019-01-01'}]])
    def test_conflict(self,query):
        api = MagicMock()
        with self.assertRaisesRegex(RuntimeError,'Conflicting'):
            wh.run('apply',api,{})
        api.batch_execute_statement.assert_not_called()

    @patch('builtins.print')
    def test_replay_read_only(self,output):
        api = MagicMock()
        row = [{'stringValue':'B001'},{'stringValue':wh.SHA},{'longValue':1},
               {'longValue':176124},{'stringValue':'2019-01-01'}]
        with patch.object(wh,'query',side_effect=[ [row], records() ]):
            wh.run('apply',api,{})
        api.batch_execute_statement.assert_not_called()
        output.assert_called_with('WAREHOUSE_B001_OK')

    @patch('builtins.print')
    def test_bad_sales(self,output):
        rows = records()
        for k,v in rows:
            if k['stringValue']=='cents':
                v['longValue'] -= 1
        with self.assertRaisesRegex(RuntimeError,'cents'):
            wh.validate(rows)

    @patch('builtins.print')
    @patch.object(wh.db,'wait')
    @patch.object(wh,'audit',return_value=False)
    def test_probe_result(self,audit,wait,output):
        api = MagicMock()
        api.describe_statement.return_value={'SubStatements':[{'Id':'last'}]}
        api.get_statement_result.return_value={'Records':records()}
        wh.run('probe',api,{})
        api.get_statement_result.assert_called_once_with(Id='last')
        output.assert_called_with('WAREHOUSE_PROBE_OK')
