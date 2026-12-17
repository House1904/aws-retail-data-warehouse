import hashlib
import io
import json
import sys
import unittest
from decimal import Decimal
from unittest.mock import MagicMock, patch
from infrastructure.build_dispatcher import generate


class AuditTests(unittest.TestCase):
    def setUp(self):
        self.res=generate()['Resources']
        self.ns={'__package__':''}
        exec(self.res['Dispatcher']['Properties']['Code']['ZipFile'],self.ns)
        self.sdk=MagicMock()
        self.table=self.sdk.resource.return_value.Table.return_value
        self.s3=self.sdk.client.return_value
        self.data={b:json.dumps(dict(batch_id=b,sequence_no=int(b[1:]))).encode()
                   for b in self.ns['APPROVED']}
        self.ns['APPROVED']={b:hashlib.sha256(blob).hexdigest() for b,blob in self.data.items()}
        entries={b:dict(sha256=h,state='COMMITTED') for b,h in self.ns['APPROVED'].items()}
        entries['B005'].update(state='QUARANTINED',manifest_version='v')
        self.row=dict(pk='STATE#PIPELINE',committed=Decimal(4),rev=Decimal(5),batches=entries)
        self.table.get_item.side_effect=lambda Key,ConsistentRead: (
            {'Item':self.row} if Key['pk']=='STATE#PIPELINE' and ConsistentRead else {})
        def fetch(Bucket,Key,VersionId='v'):
            blob=self.data[Key.split('/')[0]]
            return dict(VersionId=VersionId,ContentLength=len(blob),Body=io.BytesIO(blob))
        self.s3.get_object.side_effect=fetch

    def invoke(self,event=None):
        with patch.dict(sys.modules,boto3=self.sdk), patch.dict('os.environ',MODE='PAUSED',TABLE='t',RAW_BUCKET='raw'):
            return self.ns['handler'](event or {'action':'audit'},MagicMock())

    def test_snapshot(self):
        result=json.loads(json.dumps(self.invoke()))
        self.assertEqual(result,dict(state='AUDIT_COMPLETE',revision=5,committed=4,ready=0,
            decisions=dict(B001='REPLAY',B002='REPLAY',B003='REPLAY',B004='REPLAY',B005='QUARANTINED')))
        self.sdk.client.assert_called_once_with('s3')
        self.assertEqual(self.s3.get_object.call_count,5)
        self.assertEqual({m[0] for m in self.table.method_calls},{'get_item'})
        self.assertEqual({m[0] for m in self.s3.method_calls},{'get_object'})

    def test_busy(self):
        self.table.get_item.side_effect=None
        self.table.get_item.return_value={'Item':{'owner':'other'}}
        self.assertEqual(self.invoke(),{'state':'BUSY'})
        self.s3.get_object.assert_not_called()

    def test_race(self):
        self.table.get_item.side_effect=[{},dict(Item=self.row),dict(Item=dict(self.row,rev=6))]
        with self.assertRaises(RuntimeError):
            self.invoke()

    def test_tampered(self):
        self.data['B003']+=b' '
        self.assertEqual(self.invoke()['decisions']['B003'],'CONFLICT')

    def test_wrong_version(self):
        self.row['batches']['B005']['manifest_version']='other'
        self.assertEqual(self.invoke()['decisions']['B005'],'CONFLICT')

    def test_custom_bucket_rejected(self):
        self.assertEqual(self.invoke({'action':'audit','bucket':'other'}),{'state':'PAUSED'})
        self.s3.get_object.assert_not_called()

    def test_dispatch_replay(self):
        for b in ('B004','B005'):
            sqs,sf=MagicMock(),MagicMock()
            event={'source':'aws.s3','detail-type':'Object Created','account':'a','region':'ap-southeast-1',
                   'detail':{'bucket':{'name':'raw'},'object':{'key':b+'/manifest.json','version-id':'v1'}}}
            sqs.receive_message.return_value={'Messages':[{'Body':json.dumps(event)}]}
            result=self.ns['dispatch'](self.table,sqs,sf,dict(QUEUE_URL='q',ACCOUNT='a',RAW_BUCKET='raw'),
                                       'owner',200,self.s3)
            self.assertEqual(result['state'],'REPLAY' if b=='B004' else 'CONFLICT')
            self.s3.get_object.assert_called_with(Bucket='raw',Key=b+'/manifest.json',VersionId='v1')
            sf.start_execution.assert_not_called()
            sqs.delete_message.assert_not_called()
            self.table.update_item.assert_not_called()

    def test_permissions(self):
        rules=self.res['DispatcherRole']['Properties']['Policies'][0]['PolicyDocument']['Statement']
        actions={a for rule in rules for a in rule['Action']}
        self.assertEqual(actions,{'dynamodb:PutItem','dynamodb:DeleteItem','dynamodb:GetItem',
                                  's3:GetObject','logs:CreateLogStream','logs:PutLogEvents'})
        read=next(rule for rule in rules if 's3:GetObject' in rule['Action'])
        self.assertEqual(len(read['Resource']),5)
        self.assertNotIn('*',json.dumps(read))
        self.assertEqual(self.res['Dispatcher']['Properties']['Environment']['Variables']['MODE'],'PAUSED')
