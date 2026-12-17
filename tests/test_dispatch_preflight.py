import hashlib
import io
import json
import unittest
from unittest.mock import MagicMock,patch
from infrastructure import dispatch_preflight as p


class GateTests(unittest.TestCase):
    def setUp(self):
        self.data={k:json.dumps(dict(batch_id=k,sequence_no=int(k[1:]))).encode() for k in p.EXPECTED}
        self.refs={k:hashlib.sha256(v).hexdigest() for k,v in self.data.items()}
        self.row=dict(pk=p.r.KEY,committed=4,rev=5,batches={
            k:dict(state='COMMITTED',sha256=v) for k,v in self.refs.items()})
        self.row['batches']['B005'].update(state='QUARANTINED',manifest_version='v',error_count=5,
            report_bucket='ws-retail-quarantine-'+p.r.ACCOUNT,run='r',report_key='reports/B005/r.json')

    def route(self,b='B005',v='v'):
        return p.classify(self.row,self.refs,b,v,self.data[b])

    def test_completed(self):
        self.assertEqual({b:self.route(b) for b in p.EXPECTED},p.EXPECTED)

    def test_version_conflict(self):
        self.assertEqual(self.route(v='other'),'CONFLICT')

    def test_digest_conflict(self):
        self.data['B001']+=b' '
        self.assertEqual(self.route('B001'),'CONFLICT')

    def test_missing_version(self):
        with self.assertRaises(ValueError):
            self.route(v='null')

    def test_gap(self):
        del self.row['batches']['B003']
        with self.assertRaises(ValueError):
            self.route()

    def test_ready_wait(self):
        self.row.update(committed=0,batches={})
        self.assertEqual(self.route('B001'),'READY')
        self.assertEqual(self.route('B002'),'WAIT')

    def test_pending(self):
        for state,result in [('IN_PROGRESS','BUSY'),('FAILED','REVIEW')]:
            self.row['batches']['B005']['state']=state
            self.assertEqual(self.route(),result)

    def snapshot(self,busy=False):
        session=MagicMock(region_name=p.r.REGION)
        c=session.client.return_value
        c.get_caller_identity.return_value={'Account':p.r.ACCOUNT}
        c.get_queue_attributes.return_value={'Attributes':dict.fromkeys(p.COUNTERS,'0')}
        c.describe_state_machine.return_value=dict(status='ACTIVE',type='STANDARD',
            definition=json.dumps(dict(States={t:dict(Type='Succeed') for t in ('ETLPassed','Quarantined')})))
        c.list_executions.return_value={'executions':[{}] if busy else []}
        def read(Bucket,Key):
            blob=self.data[Key.split('/')[0]]
            return dict(Body=io.BytesIO(blob),VersionId='v',ContentLength=len(blob))
        c.get_object.side_effect=read
        with patch.object(p,'controls',return_value=self.row),patch.object(p.r,'APPROVED',self.refs),patch('builtins.print'):
            p.check(session)
        return c

    def test_snapshot(self):
        c=self.snapshot()
        self.assertEqual(c.get_object.call_count,5)
        for method,args,kw in c.method_calls:
            self.assertTrue(method.startswith(('get_','list_','describe_')),method)

    def test_running(self):
        with self.assertRaisesRegex(RuntimeError,'in progress'):
            self.snapshot(True)
