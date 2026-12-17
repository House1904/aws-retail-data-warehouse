import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier,Lock
from infrastructure.claim_probe import fixture
from lambdas.dispatch_claim import prepare


class ClaimTests(unittest.TestCase):
    def setUp(self):
        self.row,self.slot,self.p,self.other=fixture('probe')
        self.refs={b:v['sha256'] for b,v in self.row['batches'].items()}
        self.refs['B005']=self.p['entry']['sha256']
        self.blob=b'{"batch_id":"B005","sequence_no":5}'

    def plan(self):
        return prepare(self.row,self.slot['pk'],self.refs,'B005','probe-version',self.blob,'probe-bucket','probe')

    def test_keys(self):
        for k in ('key','slot'):
            self.assertTrue(self.p[k].startswith('PROBE#CLAIM#probe#'))
        self.assertNotEqual(self.p['slot'],self.p['key'])

    def test_pinned_identity(self):
        body=json.loads(self.p['payload'])
        self.assertEqual(body['version_id'],self.p['entry']['manifest_version'])
        self.assertEqual(body['expected_sha256'],self.p['entry']['sha256'])
        self.assertEqual(body['execution_name'],self.p['name'])
        self.assertEqual(self.plan(),('READY',self.p))
        self.assertNotIn('B005',self.row['batches'])

    def test_digest_conflict(self):
        self.blob+=b' '
        self.assertEqual(self.plan(),('CONFLICT',None))

    def test_quarantine(self):
        self.row['batches']['B005']=dict(self.p['entry'],state='QUARANTINED')
        self.assertEqual(self.plan(),('QUARANTINED',None))

    def test_replay(self):
        self.row['committed']=5
        self.row['batches']['B005']=dict(self.p['entry'],state='COMMITTED')
        self.assertEqual(self.plan(),('REPLAY',None))

    def test_busy(self):
        self.row['batches']['B005']=self.p['entry']
        self.assertEqual(self.plan(),('BUSY',None))

    def test_wait(self):
        self.row['committed']=3
        del self.row['batches']['B004']
        self.assertEqual(self.plan(),('WAIT',None))

    def test_racing_reservations(self):
        # Simulate a reservation takeover. The previous owner has a stale plan.
        self.slot['owner']=self.other['entry']['owner']
        barrier,lock=Barrier(2),Lock()
        def attempt(plan):
            barrier.wait()
            with lock:
                if (self.slot['phase']!='RESERVED' or self.slot['owner']!=plan['entry']['owner']
                        or self.row['rev']!=plan['rev'] or self.row['committed']!=plan['committed']
                        or plan['batch'] in self.row['batches']):
                    return False
                self.slot.update(phase='STARTING',payload_json=plan['payload'])
                self.row['batches'][plan['batch']]=plan['entry']
                self.row['rev']+=1
                return True
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(list(pool.map(attempt,[self.p,self.other])),[False,True])
        self.assertEqual((self.row['rev'],self.row['committed']),(5,4))
        self.assertEqual(self.slot['payload_json'],self.other['payload'])
