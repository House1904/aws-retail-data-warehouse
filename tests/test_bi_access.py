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
        self.exercise('install', [(0, 0), bi.EXPECTED, (True,)*8, bi.EXPECTED])

    def test_verify(self):
        self.exercise('verify', [(True,)*8, bi.EXPECTED])

    def test_reject_drift(self):
        for action, rows in [('install', [(0, 1)]), ('install', [(0, 0), (1,)]),
                             ('verify', [(True,)*7+(False,)])]:
            with self.assertRaises(RuntimeError):
                self.exercise(action, rows)
