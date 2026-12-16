import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from infrastructure.build_etl import bundle


class GlueTests(unittest.TestCase):
    def setUp(self):
        self.ns = {'__name__':'test_job'}
        exec(bundle(), self.ns)

    def test_wrong_manifest(self):
        with self.assertRaisesRegex(ValueError, 'manifest hash'):
            self.ns['process']('B001','version','run',lambda *args:b'{}',self.fail)

    def test_version_required(self):
        with self.assertRaises(ValueError):
            self.ns['process']('B001','null','run',self.fail,self.fail)

    def test_references(self):
        self.assertEqual(set(self.ns['APPROVED']), {'B001','B002','B003','B004','B005'})

    def test_types(self):
        convert = self.ns['convert']
        self.assertEqual(str(convert('2024-02-29','DATE')), '2024-02-29')
        self.assertEqual(str(convert('12.50','DECIMAL(12,2)')), '12.50')
        self.assertEqual(convert('12','INTEGER'), 12)

    def test_job_limits(self):
        template = json.loads((ROOT/'infrastructure/glue.json').read_text())
        self.assertEqual(set(template['Resources']), {'GlueRole','RetailJob'})
        job = template['Resources']['RetailJob']['Properties']
        self.assertEqual((job['MaxRetries'],job['NumberOfWorkers'],job['Timeout']), (0,2,10))
