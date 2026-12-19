import hashlib
import io
import unittest
from unittest.mock import Mock
from infrastructure import catalog_sources as c


class CatalogSourcesTests(unittest.TestCase):
    def setUp(self):
        self.run_id = 'a'*8+'-aaaa-aaaa-aaaa-'+'a'*12
        self.item = dict(sha256=c.APPROVED['B004'], manifest_version='v1', state='COMMITTED')
        self.files = [dict(table=t, key=f'tables/{t}/batch_partition=B004/run={self.run_id}/part-00000.parquet',
                           rows=1, bytes=8, sha256=hashlib.sha256(b'PAR1PAR1').hexdigest())
                      for t in c.COUNTS['B004']]
        self.report = dict(self.item, batch_id='B004', state='VALIDATED', errors=[], rows=3,
                           files=self.files, run=self.run_id)
        self.s3 = Mock()
        self.s3.list_objects_v2.return_value = dict(Contents=[dict(Key=self.files[0]['key'])])
        self.s3.get_object.return_value = dict(ContentLength=8, Body=io.BytesIO(b'PAR1PAR1'))

    def test_valid(self):
        c.plan()
        c.check_report(self.report, 'B004', self.run_id, self.item)
        c.check_partition(self.s3, self.files[0])

    def test_report_mismatches(self):
        for change in [dict(batch_id='B005'), dict(state='QUARANTINED'), dict(manifest_version='v2'),
                       dict(files=self.files[:2]), dict(files=self.files*2), dict(rows=4)]:
            with self.assertRaises(RuntimeError):
                c.check_report(dict(self.report, **change), 'B004', self.run_id, self.item)

    def test_other_run(self):
        self.files[0]['key'] = self.files[0]['key'].replace(self.run_id, 'other')
        with self.assertRaises(RuntimeError):
            c.check_report(self.report, 'B004', self.run_id, self.item)

    def test_extra_file(self):
        self.s3.list_objects_v2.return_value['Contents'].append(dict(Key='extra'))
        with self.assertRaises(RuntimeError):
            c.check_partition(self.s3, self.files[0])
        self.s3.get_object.assert_not_called()

    def test_digest_mismatch(self):
        with self.assertRaises(RuntimeError):
            c.check_partition(self.s3, dict(self.files[0], sha256='0'*64))
