import copy
import hashlib
import io
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from infrastructure.build_workflow import generate

DOC = json.loads((ROOT/'infrastructure/workflow.json').read_text())
RES = DOC['Resources']


class FakeS3:
    def get_object(self, Bucket, Key, **kwargs):
        if Key.endswith('/manifest.json'):
            assert kwargs == {'VersionId': 'm1'}
            data = self.blob
        else:
            data = self.csv
        return dict(VersionId=kwargs.get('VersionId', 'v2'), Body=io.BytesIO(data), ContentLength=len(data))


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.ns = {}
        exec(RES['Validator']['Properties']['Code']['ZipFile'], self.ns)
        self.s3 = FakeS3()
        self.s3.csv = b'x'
        self.manifest = dict(batch_id='B001', profile='initial', sequence_no=1,
                             contract_version=self.ns['CONTRACT']['version'], source_rows=11,
                             files=[dict(key='B001/'+name+'.csv', bytes=1, rows=1,
                                         sha256=hashlib.sha256(b'x').hexdigest())
                                    for name in self.ns['CONTRACT']['profiles']['initial']])
        self.event = dict(batch_id='B001', key='B001/manifest.json', bucket='raw',
                          version_id='m1', sequence_no=1)
        self.sign()

    def sign(self):
        self.s3.blob = json.dumps(self.manifest).encode()
        digest = hashlib.sha256(self.s3.blob).hexdigest()
        self.ns['APPROVED']['B001'] = digest
        self.event['expected_sha256'] = digest

    def validate(self):
        return self.ns['validate'](self.event, self.s3, 'raw')

    def test_template(self):
        self.assertEqual(DOC, generate())
        flow = RES['Workflow']['Properties']
        self.assertEqual(flow['StateMachineType'], 'STANDARD')
        states = json.loads(flow['DefinitionString'])['States']
        self.assertEqual(states['CheckResult']['Default'], 'Rejected')
        self.assertEqual(states['ValidateManifest']['Catch'][0]['Next'], 'ValidatorError')
        for action in ('sqs:', 'dynamodb:', 's3:PutObject', 's3:DeleteObject'):
            self.assertNotIn(action, json.dumps(RES))

    def test_versions(self):
        out = self.validate()
        self.assertEqual(out['file_count'], 11)
        self.assertEqual(set(out['csv_versions'].values()), {'v2'})

    def test_input(self):
        for key, value in [('bucket', 'other'), ('key', 'B002/manifest.json'), ('version_id', 'null'),
                           ('sequence_no', 2), ('expected_sha256', 'bad')]:
            with self.subTest(key=key), self.assertRaises(self.ns['Invalid']):
                self.ns['validate'](dict(self.event, **{key:value}), None, 'raw')

    def test_manifest_hash(self):
        self.s3.blob += b' '
        with self.assertRaisesRegex(self.ns['Invalid'], 'MANIFEST_HASH'):
            self.validate()

    def test_csv_hash(self):
        self.s3.csv = b'y'
        with self.assertRaisesRegex(self.ns['Invalid'], 'CSV_HASH'):
            self.validate()

    def test_duplicate_file(self):
        self.manifest['files'][1] = copy.deepcopy(self.manifest['files'][0])
        self.sign()
        with self.assertRaisesRegex(self.ns['Invalid'], 'FILE_SET'):
            self.validate()
