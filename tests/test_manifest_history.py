import hashlib
import io
import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import manifest_history as m


def response(data, version='v1'):
    return dict(Body=io.BytesIO(data), VersionId=version, ContentLength=len(data))


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.s3 = Mock()
        self.entry = dict(state='COMMITTED', sha256=hashlib.sha256(b'x').hexdigest())
        approved = patch.dict(m.pre.r.APPROVED, B001=self.entry['sha256'])
        approved.start()
        self.addCleanup(approved.stop)

    def match(self, latest='v1', data=b'x'):
        self.s3.get_object.side_effect = [response(data), response(data, latest)]
        return m.match(self.s3, 'B001', self.entry, 'v1')

    def test_missing_is_read_only(self):
        self.assertEqual(self.match(), 'MISSING')
        self.assertNotIn('manifest_version', self.entry)
        self.assertEqual(self.s3.get_object.call_args_list[0].kwargs['VersionId'], 'v1')

    def test_known(self):
        self.entry['manifest_version'] = 'v1'
        self.assertEqual(self.match(), 'MATCHED')

    def test_same_hash_different_version(self):
        self.assertRaises(RuntimeError, self.match, 'v2')

    def test_bad_content(self):
        self.assertRaises(RuntimeError, self.match, data=b'y')

    def test_conflict(self):
        self.entry['manifest_version'] = 'v2'
        self.assertRaises(RuntimeError, self.match)
        self.s3.get_object.assert_not_called()

    def test_invalid_version(self):
        self.assertRaises(RuntimeError, m.match, self.s3, 'B001', self.entry, 'null')

    def test_report(self):
        report = dict(batch_id='B001', run=m.RUN, state='VALIDATED', errors=[],
                      rows=176124, files=[{}]*11, sha256=self.entry['sha256'], manifest_version='v1')
        for run in (m.RUN, 'other'):
            report['run'] = run
            self.s3.get_object.return_value = response(json.dumps(report).encode())
            if run == m.RUN:
                self.assertEqual(m.first_version(self.s3), 'v1')
            else:
                self.assertRaises(RuntimeError, m.first_version, self.s3)

    def test_audit_guards(self):
        row = dict(rev=5, committed=4, batches={b: {} for b in ['B001', *m.SOURCES]})
        with patch.object(m.pre, 'check'), patch.object(m.pre, 'controls') as controls, \
             patch.object(m, 'first_version', return_value='v1'), \
             patch.object(m, 'SOURCES', {b: Mock() for b in m.SOURCES}), \
             patch.object(m, 'match', return_value='MISSING') as match, \
             patch.object(m.warehouse_b004.base.db, 'connection'), \
             patch.object(m.warehouse_b004, 'committed') as committed, patch('builtins.print'):
            controls.return_value = row
            committed.return_value = True
            m.audit(Mock())
            self.assertEqual(match.call_count, 4)
            committed.return_value = False
            self.assertRaises(RuntimeError, m.audit, Mock())
            committed.return_value = True
            controls.side_effect = [row, dict(row, rev=6)]
            self.assertRaises(RuntimeError, m.audit, Mock())
