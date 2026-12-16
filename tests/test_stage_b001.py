import json
import unittest
from unittest.mock import MagicMock, patch
from redshift import stage_b001 as stage

BUCKET = 'ws-retail-validated-000000000000'
RUN = '00000000-0000-4000-a000-000000000001'


class StageTests(unittest.TestCase):
    def setUp(self):
        self.counts = dict.fromkeys(stage.TABLES, 1)
        self.source = json.dumps(dict(files=[dict(key=f'B001/{t}.csv',rows=1) for t in stage.TABLES])).encode()
        self.data = b'PAR1examplePAR1'
        self.files = [dict(table=t, rows=1, sha256=stage.digest(self.data), bytes=len(self.data),
                      key=f'tables/{t}/batch_partition=B001/run={RUN}/part-00000.parquet') for t in stage.TABLES]
        self.report = dict(state='VALIDATED', batch_id='B001', run=RUN, errors=[], rows=11,
                           manifest_version='v', sha256=stage.digest(self.source), files=self.files)
        update = patch.dict(stage.REF, rows=11, manifest_sha256=stage.digest(self.source))
        update.start()
        self.addCleanup(update.stop)

    def read(self, bucket, key, version=None):
        if version:
            self.assertEqual(version, 'v')
            return self.source
        if key.startswith('reports/'):
            return json.dumps(self.report).encode()
        return self.data

    def plan(self):
        return stage.prepare(self.read, BUCKET, RUN)

    def test_exact_manifest(self):
        counts, manifests = self.plan()
        sql = stage.statements(BUCKET, counts, manifests)
        self.assertEqual(sum(x.startswith('COPY ') for x in sql), 11)
        self.assertLessEqual(len(sql), 40)
        for f in self.files:
            key, blob = manifests[f['table']]
            self.assertEqual(json.loads(blob)['entries'], [dict(url='s3://'+BUCKET+'/'+f['key'],
                mandatory=True, meta=dict(content_length=len(self.data)))])
            self.assertIn(key, '\n'.join(sql))

    def test_other_run(self):
        self.files[0]['key'] = self.files[0]['key'].replace(RUN,'other')
        with self.assertRaises(RuntimeError):
            self.plan()

    def test_quarantined(self):
        self.report['state'] = 'QUARANTINED'
        with self.assertRaises(RuntimeError):
            self.plan()

    def test_checksum(self):
        self.data = b'PAR1changedPAR1'
        with self.assertRaises(RuntimeError):
            self.plan()

    def test_duplicate_table(self):
        self.files[0] = self.files[1]
        with self.assertRaises(RuntimeError):
            self.plan()

    def test_replay_or_partial(self):
        for observed in [stage.target(self.counts), {'sales':1}, {'audit_rows':1}]:
            api, s3 = MagicMock(), MagicMock()
            with patch.object(stage, 'measure', return_value=observed), self.assertRaises(RuntimeError):
                stage.load('apply', api, {}, s3, BUCKET, self.counts, {})
            api.batch_execute_statement.assert_not_called()
            s3.put_object.assert_not_called()

    def test_verify_read_only(self):
        api, s3 = MagicMock(), MagicMock()
        with patch.object(stage,'measure',return_value=stage.target(self.counts)), patch('builtins.print'):
            stage.load('verify', api, {}, s3, BUCKET, self.counts, {})
        api.batch_execute_statement.assert_not_called()
        s3.put_object.assert_not_called()

    def test_single_batch(self):
        counts, manifests = self.plan()
        api, s3 = MagicMock(), MagicMock()
        end = stage.target(counts)
        with patch.object(stage,'measure',side_effect=[dict.fromkeys(end,0), end]), patch.object(stage.db,'wait'), patch('builtins.print'):
            stage.load('apply', api, {}, s3, BUCKET, counts, manifests)
        self.assertEqual(s3.put_object.call_count, 11)
        api.batch_execute_statement.assert_called_once()
