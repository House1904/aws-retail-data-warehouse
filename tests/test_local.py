import unittest,json,sys,tempfile
from pathlib import Path
root=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/'producer'))
import batches as b

class LocalTests(unittest.TestCase):
    def test_contract_matches_ddl(self):
        sql=(root/'redshift/01_schema.sql').read_text()
        self.assertEqual(len(b.T),11)
        for t,s in b.T.items():
            body=sql.split('stg.'+t+' (\n')[1].split(') DISTSTYLE')[0]
            actual=[line.strip().split()[:2] for line in body.splitlines()]
            self.assertEqual(actual,[[c['target'],c['type']] for c in s['columns']]+[['batch_id','VARCHAR(64)']])
    def test_order(self):
        self.assertEqual(b.gate(2,'b',{}),'WAIT')
        self.assertEqual(b.gate(2,'b',{1:'a'}),'READY')
    def test_replay(self):
        self.assertEqual(b.gate(1,'a',{1:'a'}),'REPLAY')
        self.assertEqual(b.gate(1,'b',{1:'a'}),'CONFLICT')
    def test_payload_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)
            b.write(p,4,{t:[dict.fromkeys(b.header(t),'1')] for t in b.C['profiles']['scd']})
            b.inspect(p,4)
            f=p/'raw/B004/product.csv'
            f.write_bytes(f.read_bytes().replace(b'1',b'2'))
            with self.assertRaisesRegex(ValueError,'mismatch'):b.inspect(p,4)
    def test_storage(self):
        d=json.loads((root/'infrastructure/storage.json').read_text())
        self.assertEqual(set(d['Resources']),{'Raw','Validated','Quarantine','QueryResults'})
        for zone in d['Resources'].values():
            self.assertEqual(list(zone['Properties']['PublicAccessBlockConfiguration'].values()),[True]*4)
