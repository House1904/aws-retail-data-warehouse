import io
import json
import unittest
from unittest.mock import patch,MagicMock
from redshift import etl_b002 as etl


@patch('builtins.print')
class B002Tests(unittest.TestCase):
    def setUp(self):
        self.session=MagicMock(region_name=etl.r.REGION)
        self.c=self.session.client.return_value
        self.c.get_caller_identity.return_value={'Account':etl.r.ACCOUNT}
        self.c.describe_execution.return_value={'status':'RUNNING'}

    def test_preview_no_start(self,_):
        with patch.object(etl,'preview',return_value=etl.payload('v')):
            etl.run(self.session,'preview')
        self.c.start_execution.assert_not_called()

    def test_start(self,_):
        with patch.object(etl,'preview',return_value=etl.payload('v')):
            etl.run(self.session,'start')
        args=self.c.start_execution.call_args.kwargs
        self.assertEqual(json.loads(args['input'])['batch_id'],'B002')
        self.assertEqual(args['name'],etl.NAME)
        self.assertLessEqual(len(args['name']),80)

    def test_status_no_start(self,_):
        etl.run(self.session,'status')
        self.c.start_execution.assert_not_called()

    def test_bad_account(self,_):
        self.c.get_caller_identity.return_value={'Account':'other'}
        with self.assertRaises(RuntimeError):
            etl.run(self.session,'start')
        self.c.start_execution.assert_not_called()

    def test_invalid_version(self,_):
        with self.assertRaises(RuntimeError):
            etl.payload('null')

    def test_ledger_wait(self,_):
        with patch.object(etl.r,'paused'),patch.object(etl.r,'read',return_value=None):
            with self.assertRaisesRegex(RuntimeError,'ledger'):
                etl.run(self.session,'start')
        self.c.start_execution.assert_not_called()

    def test_unversioned_output(self,_):
        self.c.get_object.return_value={'ContentLength':3,'Body':io.BytesIO(b'abc')}
        self.assertEqual(etl.validated_bytes(self.c,'key',3),b'abc')

    def test_over_limit(self,_):
        self.c.get_object.return_value={'ContentLength':4,'Body':io.BytesIO(b'abcd')}
        with self.assertRaises(RuntimeError):
            etl.validated_bytes(self.c,'key',3)
