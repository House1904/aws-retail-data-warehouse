"""Isolated DynamoDB transaction exercise. Never use the production ledger keys."""
import argparse
import hashlib
import json
import uuid
from pathlib import Path
from lambdas.dispatch_claim import prepare, request

TABLE='ws-retail-control'
REGION='ap-southeast-1'
ROOT=Path(__file__).resolve().parents[1]


def fixture(tag):
    refs=json.loads((ROOT/'tests/batch-reference.json').read_text())['batches']
    approved={b['batch']:b['manifest_sha256'] for b in refs}
    prefix='PROBE#CLAIM#'+tag
    row=dict(pk=prefix+'#STATE',probe_id=tag,committed=4,rev=4,batches={
        b:dict(sha256=h,state='COMMITTED') for b,h in approved.items() if b!='B005'})
    slot=dict(pk=prefix+'#LOCK',probe_id=tag,owner=tag,phase='RESERVED')
    blob=b'{"batch_id":"B005","sequence_no":5}'
    approved['B005']=hashlib.sha256(blob).hexdigest()
    def plan(owner):
        route,p=prepare(row,slot['pk'],approved,'B005','probe-version',blob,'probe-bucket',owner)
        if route!='READY':
            raise ValueError('Check synthetic manifest: '+route)
        return p
    return row,slot,plan(tag),plan(tag+'-other')


def exercise(db):
    from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
    tag=uuid.uuid4().hex
    row,slot,claim,other=fixture(tag)
    print('PROBE#CLAIM#'+tag,flush=True)
    enc=TypeSerializer().serialize
    dec=TypeDeserializer().deserialize

    def read(item):
        result=db.get_item(TableName=TABLE,Key={'pk':enc(item['pk'])},ConsistentRead=True)
        return dec({'M':result['Item']}) if 'Item' in result else None

    def rejected(plan):
        try:
            db.transact_write_items(**request(TABLE,plan))
        except db.exceptions.TransactionCanceledException as exc:
            if any(x.get('Code')=='ConditionalCheckFailed' for x in exc.response.get('CancellationReasons',[])):
                return
            raise
        raise RuntimeError('Invalid claim accepted')

    def check(ok):
        if not ok:
            raise RuntimeError('Unexpected claim state')

    try:
        for item in (row,slot):
            db.put_item(TableName=TABLE,Item=enc(item)['M'],ConditionExpression='attribute_not_exists(pk)')
        rejected(other)
        rejected(dict(claim,rev=3))
        check(read(row)==row and read(slot)==slot)
        print('WRONG_OWNER_AND_STALE_REV_BLOCKED')
        req=request(TABLE,claim)
        db.transact_write_items(**req)
        db.transact_write_items(**req)
        rejected(other)
        check(read(row)==dict(row,rev=5,batches=dict(row['batches'],B005=claim['entry'])))
        check(read(slot)==dict(slot,phase='STARTING',execution_name=claim['name'],payload_json=claim['payload']))
        print('CLAIM_RETRY_OK rev=5 committed=4')
    finally:
        for item in (row,slot):
            db.delete_item(TableName=TABLE,Key={'pk':enc(item['pk'])},
                ConditionExpression='attribute_not_exists(pk) OR probe_id=:tag',
                ExpressionAttributeValues={':tag':enc(tag)})
    check(read(row) is None and read(slot) is None)
    print('CLAIM_PROBE_OK')


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('mode',choices=['preview','probe'])
    if parser.parse_args().mode=='preview':
        fixture('preview')
        print('CLAIM_PLAN_OK isolated keys only')
    else:
        import boto3
        session=boto3.Session(region_name=REGION)
        if session.client('sts').get_caller_identity()['Account']!='472158500761':
            raise RuntimeError('Wrong AWS account')
        exercise(session.client('dynamodb'))
