from copy import deepcopy
import unittest
from unittest.mock import Mock, patch
from infrastructure import manifest_backfill as m


class VersionRepairTests(unittest.TestCase):
    def setUp(self):
        output = patch("builtins.print")
        output.start()
        self.addCleanup(output.stop)
        entries = {b: dict(state='COMMITTED', sha256=m.r.APPROVED[b]) for b in m.PINNED}
        entries['B005'] = dict(state='QUARANTINED', sha256=m.r.APPROVED['B005'],
                               error_count=5, manifest_version='untouched')
        self.row = dict(pk=m.r.KEY, rev=5, committed=4, batches=entries)
        self.after = m.target(self.row)
        self.session = Mock()
        self.write = self.session.client.return_value.transact_write_items
        for obj, name in [(m.pre,'check'), (m.pre,'controls'), (m.history,'audit'), (m,'request')]:
            p = patch.object(obj, name)
            setattr(self, name, p.start())
            self.addCleanup(p.stop)
        self.audit.return_value = self.row, dict(m.PINNED)
        self.controls.return_value = self.after

    def test_exact_diff(self):
        copy = deepcopy(self.after)
        for b, v in m.PINNED.items():
            self.assertEqual(copy['batches'][b].pop('manifest_version'), v)
        self.assertEqual(copy, self.row)

    def test_transaction(self):
        lock, update = original_request(self.row, lambda x: x)
        self.assertEqual(lock['ConditionCheck']['Key'], {'pk':'LOCK#PIPELINE'})
        self.assertEqual(lock['ConditionCheck']['ConditionExpression'], 'attribute_not_exists(pk)')
        u = update['Update']
        self.assertEqual(u['Key'], {'pk':'STATE#PIPELINE'})
        self.assertEqual(u['ExpressionAttributeValues'][':before'], self.row['batches'])
        self.assertEqual(u['ConditionExpression'], '#r = :rev AND #c = :count AND #b = :before')
        self.assertEqual(u['UpdateExpression'], 'SET '+', '.join(
            f'#b.#{b}.#v = :{b}' for b in ('B001','B002','B003','B004')))

    def test_partial_or_conflict(self):
        for value in (m.PINNED['B001'], 'other', None):
            self.row['batches']['B001']['manifest_version'] = value
            self.assertRaises(RuntimeError, m.run, self.session, 'apply')
        self.write.assert_not_called()

    def test_stale_or_wrong_state(self):
        for edit in [dict(rev=6), dict(committed=3), dict(pk='other')]:
            self.assertRaises(RuntimeError, m.target, dict(self.row, **edit))
        self.row['batches']['B005']['error_count'] = 0
        self.assertRaises(RuntimeError, m.target, self.row)

    def test_read_only(self):
        self.controls.return_value = self.row
        m.run(self.session, 'preview')
        self.assertRaises(RuntimeError, m.run, self.session, 'verify')
        self.controls.return_value = self.after
        m.run(self.session, 'verify')
        self.write.assert_not_called()
        self.audit.assert_not_called()

    def test_changed_evidence(self):
        self.audit.return_value = self.row, {}
        self.assertRaises(RuntimeError, m.run, self.session, 'apply')
        self.write.assert_not_called()

    def test_apply_retry(self):
        m.run(self.session, 'apply')
        self.audit.return_value = self.after, m.PINNED
        m.run(self.session, 'apply')
        self.write.assert_called_once_with(TransactItems=self.request.return_value)

    def test_changed_after_write(self):
        self.controls.return_value = self.row
        self.assertRaises(RuntimeError, m.run, self.session, 'apply')
        self.write.assert_called_once()

    def test_transaction_rejected(self):
        self.write.side_effect = RuntimeError('condition failed')
        self.assertRaisesRegex(RuntimeError, 'condition failed', m.run, self.session, 'apply')
        self.write.assert_called_once()
        self.controls.assert_not_called()


original_request = m.request
