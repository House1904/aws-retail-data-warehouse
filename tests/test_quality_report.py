import io
import json
import unittest
from pathlib import Path
from lambdas.quality_report import read_report

ROOT = Path(__file__).resolve().parents[1]


class QualityTests(unittest.TestCase):
    def setUp(self):
        self.v = dict(state='VALIDATED', batch_id='B001', source_rows=3, manifest_sha256='abc',
                      manifest_version='ver', file_count=1, csv_versions={'B001/store.csv':'v1'})
        self.report = dict(batch_id='B001', run='test', rows=3, sha256='abc', manifest_version='ver',
                           files=[dict(table='store', rows=3, bytes=100, sha256='a'*64,
                                       key='tables/store/batch_partition=B001/run=test/part-00000.parquet')],
                           state='VALIDATED', errors=[])
        self.zones = ['validated']

    def list_objects_v2(self, Bucket, Prefix, MaxKeys):
        self.assertEqual(Prefix, 'reports/B001/test.json')
        return {'Contents':[{'Key':Prefix}]} if Bucket.split('-')[2] in self.zones else {}

    def get_object(self, Bucket, Key):
        return dict(Body=io.BytesIO(json.dumps(self.report).encode()))

    def read(self):
        return read_report(dict(validation=self.v, run='test'), self, '123')

    def test_valid(self):
        self.assertEqual(self.read()['file_count'], 1)

    def test_quarantine(self):
        self.zones = ['quarantine']
        self.report.update(files=[], errors=['dq'], state='QUARANTINED')
        self.assertEqual(self.read()['error_count'], 1)

    def test_missing_or_two(self):
        for zones in ([], ['validated', 'quarantine']):
            self.zones = zones
            with self.assertRaises(ValueError):
                self.read()

    def test_wrong_zone(self):
        self.zones = ['quarantine']
        with self.assertRaises(ValueError):
            self.read()

    def test_identity(self):
        for key in ('batch_id', 'sha256', 'run', 'manifest_version', 'rows', 'state'):
            old = self.report[key]
            self.report[key] = 'wrong'
            with self.assertRaises(ValueError):
                self.read()
            self.report[key] = old

    def test_output(self):
        for key in ('rows', 'key', 'table', 'sha256'):
            f = self.report['files'][0]
            old = f[key]
            f[key] = 0 if key == 'rows' else 'wrong'
            with self.assertRaises(ValueError):
                self.read()
            f[key] = old

    def test_sync(self):
        flow = json.loads((ROOT/'step-functions/validate.asl.json').read_text())
        states = flow['States']
        job = states['RunGlueJob']
        self.assertTrue(job['Resource'].endswith('glue:startJobRun.sync'))
        self.assertNotIn('Retry', job)
        self.assertEqual(job['Parameters']['Arguments']['--RUN_TOKEN.$'], '$.etl.run')
        self.assertEqual(job['Next'], 'ReadQualityReport')
        self.assertEqual(states['CheckDataQuality']['Default'], 'ReportError')
        self.assertGreater(flow['TimeoutSeconds'], job['TimeoutSeconds'])
