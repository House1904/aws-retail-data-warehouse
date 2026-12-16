import unittest
from unittest.mock import MagicMock, patch
from redshift import reconcile_b001 as r


class ReconcileTests(unittest.TestCase):
    def setUp(self):
        self.session = MagicMock(region_name=r.REGION)
        self.client = self.session.client.return_value
        self.client.get_caller_identity.return_value = {'Account':r.ACCOUNT}
        self.client.get_schedule.return_value = {'State':'DISABLED'}
        self.client.get_function_configuration.return_value = {
            'Environment':{'Variables':{'MODE':'PAUSED','TABLE':r.TABLE}}}
        self.verify = self.mock(r.wh,'run')
        self.mock(r.wh.db,'connection')
        self.read = self.mock(r,'read')
        self.read.return_value = None
        self.put = self.mock(r,'initialize')
        output = patch('builtins.print')
        output.start()
        self.addCleanup(output.stop)

    def mock(self,obj,name):
        objpatch = patch.object(obj,name)
        self.addCleanup(objpatch.stop)
        return objpatch.start()

    def test_preview(self):
        r.run('preview',self.session)
        self.assertEqual(self.verify.call_args.args[0],'verify')
        self.put.assert_not_called()

    def test_create(self):
        self.read.side_effect=[None,None,r.seed()]
        r.run('apply',self.session)
        self.put.assert_called_once_with(self.client)

    def test_repeat(self):
        self.read.side_effect=[None,r.seed(),r.seed()]
        r.run('apply',self.session)
        self.put.assert_not_called()

    def test_no_audit(self):
        self.verify.side_effect=RuntimeError('B001 not committed')
        self.blocked()

    def blocked(self,action='apply'):
        with self.assertRaises(RuntimeError):
            r.run(action,self.session)
        self.put.assert_not_called()

    def test_lock(self):
        self.read.return_value={'pk':r.SLOT}
        self.blocked()

    def test_conflict(self):
        row=r.seed()
        row['batches']['B001']['sha256']='0'*64
        self.read.side_effect=[None,row]
        self.blocked()

    def test_schedule(self):
        self.client.get_schedule.return_value={'State':'ENABLED'}
        self.blocked()

    def test_live(self):
        self.client.get_function_configuration.return_value['Environment']['Variables']['MODE']='LIVE'
        self.blocked()

    def test_missing(self):
        self.blocked('verify')

    def test_wrong_account(self):
        self.client.get_caller_identity.return_value={'Account':'other'}
        self.blocked()
