import io
import sys
import unittest
from unittest.mock import Mock, patch
from infrastructure import e2e_storage as e


class E2EStorageTests(unittest.TestCase):
    def test_plan(self):
        e.run('plan')
        self.assertEqual(set(e.template()['Resources']),{'Scratch','RetailJob','GlueRole'})

    def test_write_scope(self):
        role=e.template()['Resources']['GlueRole']['Properties']
        for s in role['Policies'][0]['PolicyDocument']['Statement']:
            if any(a.startswith(('s3:Put','s3:Delete','s3:Abort')) for a in s['Action']):
                self.assertTrue(all(x['Fn::Sub'].startswith('${Scratch.Arn}/') for x in s['Resource']))

    def test_bound(self):
        job=e.template()['Resources']['RetailJob']['Properties']
        self.assertEqual(job['NonOverridableArguments'],{'--E2E_BUCKET':{'Ref':'Scratch'}})
        self.assertNotEqual(job['Name'],'ws-retail-etl')

    def simulate(self,batch,zone):
        ns={'__name__':'sandbox'}
        exec(e.script(),ns)
        fake=Mock()
        utils=Mock()
        utils.getResolvedOptions.return_value=dict(BATCH_ID=batch,MANIFEST_VERSION='v',
                                                   RUN_TOKEN='run',E2E_BUCKET='test-only')
        fake.client.return_value.get_caller_identity.return_value={'Account':e.ACCOUNT}
        def process(b,v,t,get,put):
            put(zone,'reports/'+b+'/run.json',b'data')
            return dict(batch_id=b,state=zone,rows=0,errors=[])
        ns['process']=process
        with patch.dict(sys.modules,{'boto3':fake,'awsglue':Mock(),'awsglue.utils':utils}):
            ns['main']()
        fake.client.return_value.put_object.assert_called_once_with(
            Bucket='test-only',Key=zone+'/reports/'+batch+'/run.json',
            Body=b'data',ContentType='application/json')

    def test_positive(self):
        self.simulate('B004','validated')

    def test_negative(self):
        self.simulate('B005','quarantine')

    def test_unknown(self):
        with self.assertRaisesRegex(ValueError,'Unexpected E2E batch'):
            self.simulate('B003','validated')

    def test_prevent_main(self):
        s3=Mock()
        with self.assertRaises(RuntimeError):
            e.artifact(s3,e.RAW,True)
        s3.put_object.assert_not_called()

    def test_install(self):
        s3=Mock()
        s3.get_object.return_value={'Body':io.BytesIO(e.script())}
        e.artifact(s3,e.STACK+'-scratch-test',True)
        self.assertEqual(s3.put_object.call_args.kwargs['IfNoneMatch'],'*')

    def test_bad_artifact(self):
        s3=Mock()
        s3.get_object.return_value={'Body':io.BytesIO(b'unexpected')}
        with self.assertRaises(RuntimeError):
            e.artifact(s3,e.STACK+'-scratch-test',False)
        s3.put_object.assert_not_called()
