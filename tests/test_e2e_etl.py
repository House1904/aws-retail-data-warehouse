import io
import json
import unittest
from unittest.mock import Mock,patch
from infrastructure import e2e_etl as e


class IsolatedRuns(unittest.TestCase):
    def setUp(self):
        self.bucket=e.storage.STACK+'-scratch-demo'
        self.s3=Mock()
        self.glue=Mock()
        self.data={e.storage.key():b'script'}
        self.jobs=[]
        self.glue.get_job_runs.return_value={'JobRuns':self.jobs}
        def get(**kw):
            blob=self.data[kw['Key']]
            return {'Body':io.BytesIO(blob),'ContentLength':len(blob)}
        self.s3.get_object.side_effect=get

    def add(self,b):
        t=str(e.uuid4())
        args=e.arguments(b,t)
        self.data[e.receipt(b)]=json.dumps(args).encode()
        self.jobs.insert(0,dict(Id='jr_'+b,Arguments=args,JobRunState='SUCCEEDED'))
        files=[]
        ok=b=='B004'
        if ok:
            for name in e.COUNTS[b]:
                key=f'tables/{name}/batch_partition=B004/run={t}/part-00000.parquet'
                blob=b'PAR1samplePAR1'
                self.data['validated/'+key]=blob
                files.append(dict(table=name,key=key,rows=1,bytes=len(blob),sha256=e.sha256(blob).hexdigest()))
        zone='validated' if ok else 'quarantine'
        path=f'{zone}/reports/{b}/{t}.json'
        self.data[path]=json.dumps(dict(batch_id=b,run=t,manifest_version=e.VERSIONS[b],
            sha256=e.APPROVED[b],state='VALIDATED' if ok else 'QUARANTINED',
            rows=3 if ok else 7,files=files,errors=[] if ok else e.etl_b005.ERRORS)).encode()
        return path

    def inspect(self,*batches):
        self.s3.list_objects_v2.return_value={'Contents':[{'Key':k} for k in self.data]}
        return e.inspect(self.s3,self.glue,self.bucket,batches)

    def test_sequence(self):
        self.assertTrue(self.inspect())
        self.add('B004')
        self.assertTrue(self.inspect('B004'))
        self.add('B005')
        self.assertTrue(self.inspect('B004','B005'))

    def test_running(self):
        self.add('B004')
        self.jobs[0]['JobRunState']='RUNNING'
        self.assertFalse(self.inspect('B004'))

    def test_corruption(self):
        self.add('B004')
        self.data[next(k for k in self.data if k.endswith('.parquet'))]=b'PAR1damagePAR1'
        with self.assertRaisesRegex(RuntimeError,'Parquet mismatch'):
            self.inspect('B004')

    def test_bad_errors(self):
        self.add('B004')
        path=self.add('B005')
        obj=json.loads(self.data[path])
        obj['errors'].pop()
        self.data[path]=json.dumps(obj).encode()
        with self.assertRaisesRegex(RuntimeError,'Report mismatch'):
            self.inspect('B004','B005')

    def test_wrong_zone(self):
        self.add('B004')
        self.add('B005')
        self.data['validated/reports/B005/bad.json']=b'{}'
        with self.assertRaisesRegex(RuntimeError,'Unexpected scratch'):
            self.inspect('B004','B005')

    def test_no_repeat(self):
        self.add('B004')
        with self.assertRaisesRegex(RuntimeError,'run count'):
            self.inspect()

    def test_no_second_first(self):
        with self.assertRaisesRegex(RuntimeError,'run count'):
            self.inspect('B004')

    def test_conditional(self):
        self.s3.put_object.side_effect=RuntimeError('reserved')
        with self.assertRaisesRegex(RuntimeError,'reserved'):
            e.launch(self.s3,self.glue,self.bucket,'B004')
        self.assertEqual(self.s3.put_object.call_args.kwargs['IfNoneMatch'],'*')
        self.glue.start_job_run.assert_not_called()

    def test_launch(self):
        self.glue.start_job_run.return_value={'JobRunId':'example'}
        e.launch(self.s3,self.glue,self.bucket,'B004')
        saved=json.loads(self.s3.put_object.call_args.kwargs['Body'])
        self.glue.start_job_run.assert_called_once_with(JobName='ws-retail-e2e-etl',Arguments=saved)

    def test_main_blocked(self):
        with self.assertRaises(RuntimeError):
            e.launch(self.s3,self.glue,e.storage.RAW,'B004')
        self.s3.put_object.assert_not_called()

    def test_invalid_batch(self):
        with self.assertRaises(RuntimeError):
            e.run('start','B001')

    @patch.object(e,'fetch',return_value=(b'bad','wrong'))
    def test_wrong_source(self,fetch):
        with self.assertRaisesRegex(RuntimeError,'Manifest drift'):
            e.sources(self.s3,'B004')
