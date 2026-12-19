"""Replay identical S3 events twice per terminal batch on the Phase 12B sandbox."""
import argparse
import json
from uuid import uuid4
from infrastructure import activation_sandbox as box, activation_gate as gate, empty_tick
from redshift.reconcile_b001 import require

KEY = 'PROBE#DUPLICATE#12C'
ROUTES = {'B004':'REPLAY', 'B005':'QUARANTINED'}


def payload(row, batch):
    require(batch in ROUTES, 'Unexpected batch')
    version = row['batches'][batch]['manifest_version']
    require(isinstance(version,str) and version.strip() not in ('','null'), 'Missing version')
    obj = {'key':batch+'/manifest.json','version-id':version}
    return json.dumps({'source':'aws.s3','detail-type':'Object Created','id':str(uuid4()),
                       'account':box.r.ACCOUNT,'region':box.r.REGION,
                       'detail':{'bucket':{'name':box.RAW},'object':obj}})


def proof(db):
    return db.get_item(Key={'pk':KEY},ConsistentRead=True).get('Item')


def check_proof(item,sid):
    require(item and item.get('stack_id')==sid and item.get('routes')==ROUTES,
            'Missing duplicate evidence for this stack')
    ids = item.get('message_ids')
    require(isinstance(ids,list) and len(ids)==4 and all(isinstance(i,str) and i for i in ids)
            and len(set(ids))==4, 'Expected four distinct message IDs')


def replay(db,sqs,client,row):
    ids = []
    for batch,decision in ROUTES.items():
        body = payload(row,batch)
        for n in (1,2):
            box.check(db,row)
            box.counts(sqs,0)
            mid = sqs.send_message(QueueUrl=box.URL,MessageBody=body)['MessageId']
            require(mid and mid not in ids,'Unexpected SQS message ID')
            ids.append(mid)
            box.counts(sqs,1)
            box.tick(client,dict(state='ACKED',batch_id=batch,decision=decision))
            box.check(db,row)
            box.counts(sqs,0)
            print('DUPLICATE_ACK_OK',batch,decision,n,mid,flush=True)
    box.tick(client,{'state':'EMPTY'})
    box.check(db,row)
    box.counts(sqs,0)
    return ids


def exercise(session,sid,db,sqs,row):
    client = session.client('lambda')
    cf = session.client('cloudformation')
    db.put_item(Item=row,ConditionExpression='attribute_not_exists(pk)')
    box.check(db,row)
    try:
        box.switch(cf,sid,'LIVE')
        require(box.deployed(session,'LIVE')==sid,'Unexpected sandbox')
        ids = replay(db,sqs,client,row)
    finally:
        box.rollback(session,sid)
    box.tick(client,{'state':'PAUSED'})
    box.check(db,row)
    box.counts(sqs,0)
    item = dict(pk=KEY,stack_id=sid,routes=ROUTES,message_ids=ids)
    check_proof(item,sid)
    db.put_item(Item=item,ConditionExpression='attribute_not_exists(pk)')


def run(action,session=None):
    require(action in ('plan','preview','probe','verify'),'Unknown action')
    empty_tick.plan()
    print('DUPLICATE_TICK_PLAN_OK B004 B005 4 messages SANDBOX_ONLY')
    if action=='plan':
        return
    gate.audit(session)
    row = gate.access.a.snapshot(session)
    sid = box.deployed(session,'PAUSED')
    db = session.resource('dynamodb').Table(box.STACK)
    sqs = session.client('sqs')
    require(empty_tick.proof(db)==dict(pk=empty_tick.KEY,stack_id=sid,states=empty_tick.SEQUENCE),
            'Missing 12B proof for this sandbox')
    if action in ('preview','probe'):
        empty_tick.empty(db,sqs)
        require(proof(db) is None,'Existing 12C result. Use verify.')
        if action=='preview':
            print('DUPLICATE_TICK_PREVIEW_OK REUSE_12B PAUSED NO_SEND')
            return
        exercise(session,sid,db,sqs,row)
    require(box.deployed(session,'PAUSED')==sid,'Unexpected sandbox')
    box.check(db,row)
    box.counts(sqs,0)
    check_proof(proof(db),sid)
    require(gate.access.a.snapshot(session)==row,'Main ledger changed')
    print('DUPLICATE_TICK_OK',action,'4 ACKS PAUSED MAIN_UNCHANGED')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','probe','verify'])
    mode = parser.parse_args().action
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=gate.REGION)
    run(mode,aws)
