import unittest
from unittest.mock import Mock, patch

from infrastructure import bi_access as bi


class TestBiAccess(unittest.TestCase):
    def test_scope(self):
        sql = bi.plan()
        encoded = bi.credential('TestOnly1234567890ABC', bytes(32))
        cmds = bi.statements(sql, encoded)
        self.assertNotIn('TestOnly', str(cmds))
        self.assertEqual([x for x in cmds if x.startswith('GRANT')], [
            'GRANT USAGE ON SCHEMA ws_bi TO ws_bi_reader',
            'GRANT USAGE ON SCHEMA dw TO ws_bi_reader',
            'GRANT SELECT ON TABLE ws_bi.sales_v1 TO ws_bi_reader'])
        self.assertIn('CREATE VIEW ws_bi.sales_v1 AS '+sql, cmds)

    def test_bad_inputs(self):
        for value in ['short', 'a'*30, 'A1a'+chr(39)*25]:
            with self.assertRaises(RuntimeError):
                bi.credential(value, bytes(32))
        with self.assertRaises(RuntimeError):
            bi.statements('SELECT 1', 'invalid')

    def exercise(self, action, rows):
        session = unittest.mock.MagicMock()
        with patch.object(bi.bi_network, 'run'), patch.object(bi.db, 'connection'), \
                patch.object(bi, 'row', side_effect=rows), patch.object(bi, 'paused'), \
                patch.object(bi, 'install') as create:
            bi.run(session, action, 'SELECT 1')
            self.assertEqual(create.call_count, int(action == 'install'))

    def test_preview(self):
        self.exercise('preview', [(0, 0), bi.EXPECTED])

    def test_install(self):
        self.exercise('install', [(0, 0), bi.EXPECTED, (True,)*22, bi.EXPECTED])

    def test_verify(self):
        self.exercise('verify', [(True,)*22, bi.EXPECTED])

    def test_reject_drift(self):
        for action, rows in [('install', [(0, 1)]), ('install', [(0, 0), (1,)]),
                             ('verify', [(True,)*21+(False,)])]:
            with self.assertRaises(RuntimeError):
                self.exercise(action, rows)

    def test_repair(self):
        missing = (True,)*4 + (False,) + (True,)*17
        good = (True,)*22
        for flags in (missing, good, good[:-1]+(False,)):
            session = unittest.mock.MagicMock()
            api = session.client.return_value
            with patch.object(bi.bi_network, 'run'), patch.object(bi.db, 'connection', return_value={}), \
                    patch.object(bi.db, 'wait'), patch.object(bi, 'paused'), \
                    patch.object(bi, 'row', side_effect=[flags, good]), patch.object(bi, 'metrics'):
                if not flags[-1]:
                    with self.assertRaises(RuntimeError):
                        bi.run(session, 'repair', 'SELECT 1')
                else:
                    bi.run(session, 'repair', 'SELECT 1')
                if flags == missing:
                    api.execute_statement.assert_called_once_with(Sql=bi.USAGE)
                else:
                    api.execute_statement.assert_not_called()
