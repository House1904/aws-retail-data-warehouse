import json,sys,unittest
from pathlib import Path
root=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root))
from infrastructure.build_ingestion import generate
class Missing(Exception):
    response={'ResponseMetadata':{'HTTPStatusCode':404}}
class Fake:
    def __init__(self):self.items={}
    def head_object(self,Key,**kwargs):
        if Key not in self.items:raise Missing()
        return self.items[Key]
    def generate_presigned_url(self,operation,Params,ExpiresIn,HttpMethod):
        assert Params['IfNoneMatch']=='*' and ExpiresIn==900
        return 'mock'
    def put_object(self,Key,ChecksumSHA256,IfNoneMatch,**kwargs):
        assert Key not in self.items and IfNoneMatch=='*'
        self.items[Key]=dict(ChecksumSHA256=ChecksumSHA256)
class TestAPI(unittest.TestCase):
    def setUp(self):
        self.doc=json.loads((root/'infrastructure/ingestion.json').read_text())
        self.ns={}
        exec(self.doc['Resources']['Handler']['Properties']['Code']['ZipFile'],self.ns)
        self.s=Fake()
        self.m={'batch_id':'B001','files':[dict(key='B001/store.csv',bytes=8,sha256='ab'*32)]}
        self.approved={'B001':self.ns['hashlib'].sha256((json.dumps(self.m,sort_keys=True,indent=2)+'\n').encode()).hexdigest()}
    def call(self,op):
        return self.ns['process'](self.s,'raw','POST /batches/'+op,self.m,self.approved)
    def test_template(self):
        self.assertEqual(self.doc,generate())
        for op in ('Init','Complete'):
            self.assertEqual(self.doc['Resources'][op+'Route']['Properties']['AuthorizationType'],'AWS_IAM')
    def test_missing(self):
        self.assertEqual(self.call('complete')['statusCode'],409)
        self.assertFalse(self.s.items)
    def test_changed(self):
        self.m['files'][0]['key']='other'
        self.assertEqual(self.call('init')['statusCode'],409)
    def test_checksum(self):
        self.s.items['B001/store.csv']=dict(ContentLength=8,ChecksumSHA256='wrong')
        self.assertEqual(self.call('complete')['statusCode'],409)
    def test_retry(self):
        item=json.loads(self.call('init')['body'])['uploads'][0]
        self.s.items[item['key']]=dict(ContentLength=8,ChecksumSHA256=item['headers']['x-amz-checksum-sha256'])
        self.assertEqual(json.loads(self.call('init')['body'])['uploads'],[])
        for expected in ['COMPLETE','ALREADY_COMPLETE']:
            self.assertEqual(json.loads(self.call('complete')['body'])['state'],expected)
