"""Synthetic workflow outcomes and disposable DynamoDB keys. No real SQS receive/delete."""
import argparse
import hashlib
import json
import uuid
from unittest.mock import Mock
from . import dispatch_preflight as pre
from lambdas.dispatch_claim import prepare
from lambdas.dispatch_finish import outcome, finish_request, acknowledge_terminal, ensure

TABLE=pre.r.TABLE
ACCOUNT=pre.r.ACCOUNT
WORKFLOW=f'arn:aws:states:{pre.r.REGION}:{ACCOUNT}:stateMachine:ws-retail-workflow'


def fixture(batch,tag):
    ensure(batch in ('B004','B005') and len(tag)==32 and all(c in '0123456789abcdef' for c in tag))
    prefix='PROBE#FINISH#'+tag
    n=int(batch[1:])-1
    blob=json.dumps(dict(batch_id=batch,sequence_no=n+1)).encode()
    sha=hashlib.sha256(blob).hexdigest()
    approved=dict(pre.r.APPROVED,**{batch:sha})
    row=dict(pk=prefix+'#STATE',probe_id=tag,rev=n,committed=n,batches={
        b:dict(state='COMMITTED',sha256=approved[b]) for b in approved if b<batch})
    route,plan=prepare(row,prefix+'#LOCK',approved,batch,'probe-version',blob,pre.RAW,tag)
    ensure(route=='READY')
    row['rev']+=1
    row['batches'][batch]=plan['entry']
    arn=WORKFLOW.replace(':stateMachine:',':execution:')+':'+plan['name']
    slot=dict(pk=plan['slot'],probe_id=tag,phase='STARTED',owner=tag,execution_name=plan['name'],
              payload_json=plan['payload'],workflow_arn=WORKFLOW,execution_arn=arn)
    run=str(uuid.UUID(tag))
    ok=batch=='B004'
    rows,count,zone=(3,3,'validated') if ok else (7,5,'quarantine')
    out=json.loads(plan['payload'])
    out.update(etl=dict(run=run),validation=dict(state='VALIDATED',batch_id=batch,manifest_sha256=sha,
               manifest_version='probe-version',source_rows=rows,file_count=count),
               quality=dict(batch_id=batch,state='VALIDATED' if ok else 'QUARANTINED',
               rows=rows,file_count=count if ok else 0,error_count=0 if ok else 5,run=run,
               report_bucket=f'ws-retail-{zone}-{ACCOUNT}',report_key=f'reports/{batch}/{run}.json'))
    if ok:
        out.update(commitIntent='commit',stagePlan=dict(batch=batch,run=run,sha=sha,intent='stage'))
        for key,prefix,state in [('staging','stage','STAGE_VERIFIED'),('warehouse','commit','WAREHOUSE_CONFIRMED')]:
            out[key]=dict(state=state,batch=batch,run=run,statement_id=prefix)
            out[prefix+'Query']=dict(id=prefix)
            out[prefix+'Result']=dict(Id=prefix,Status='FINISHED')
        out['warehouse']['intent']='commit'
    found=dict(name=plan['name'],executionArn=arn,stateMachineArn=WORKFLOW,
               input=plan['payload'],output=json.dumps(out),status='SUCCEEDED')
    return row,slot,found,approved,blob


def exercise(db,batch):
    from boto3.dynamodb.types import TypeSerializer, TypeDeserializer
    enc=TypeSerializer().serialize
    dec=TypeDeserializer().deserialize
    tag=uuid.uuid4().hex
    row,slot,found,approved,blob=fixture(batch,tag)
    print(row['pk'],flush=True)
    after=outcome(row,slot,found,approved,WORKFLOW,ACCOUNT)
    fake=Mock()

    def read(obj):
        result=db.get_item(TableName=TABLE,Key={'pk':enc(obj['pk'])},ConsistentRead=True)
        return dec({'M':result['Item']}) if 'Item' in result else None

    def ack(snapshot):
        return acknowledge_terminal(fake,'fake-queue','fake-handle',snapshot,approved,batch,'probe-version',blob)

    try:
        for obj in (row,slot):
            db.put_item(TableName=TABLE,Item=enc(obj)['M'],ConditionExpression='attribute_not_exists(pk)')
        ensure(not ack(read(row)))
        for stale,lock in [(dict(row,rev=row['rev']-1),slot),(row,dict(slot,owner='other'))]:
            try:
                db.transact_write_items(**finish_request(TABLE,stale,lock,dict(after,rev=stale['rev']+1),enc))
            except db.exceptions.TransactionCanceledException as exc:
                if not any(x.get('Code')=='ConditionalCheckFailed' for x in exc.response.get('CancellationReasons',[])):
                    raise
            else:
                raise RuntimeError('Stale transaction accepted')
        ensure(read(row)==row and read(slot)==slot)
        req=finish_request(TABLE,row,slot,after,enc)
        db.transact_write_items(**req)
        db.transact_write_items(**req)
        actual=read(row)
        ensure(actual==after and read(slot) is None and ack(actual))
        fake.delete_message.assert_called_once_with(QueueUrl='fake-queue',ReceiptHandle='fake-handle')
        print(batch,actual['batches'][batch]['state'],'committed',actual['committed'],'MOCK_ACK_OK')
    finally:
        for obj in (row,slot):
            db.delete_item(TableName=TABLE,Key={'pk':enc(obj['pk'])},
                ConditionExpression='attribute_not_exists(pk) OR probe_id=:tag',
                ExpressionAttributeValues={':tag':enc(tag)})
    ensure(read(row) is None and read(slot) is None)
    print('FINISH_KEYS_CLEAN',batch)


def run(mode,session=None):
    ensure(mode in ('preview','probe'))
    for batch in ('B004','B005'):
        row,slot,found,approved,_=fixture(batch,'a'*32)
        outcome(row,slot,found,approved,WORKFLOW,ACCOUNT)
    print('FINISH_PLAN_OK isolated keys only, simulated SQS')
    if mode=='preview':
        return
    pre.check(session)
    for batch in ('B004','B005'):
        exercise(session.client('dynamodb'),batch)
    pre.check(session)
    print('FINISH_PROBE_OK')


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('mode',choices=['preview','probe'])
    mode=p.parse_args().mode
    if mode=='preview':
        run(mode)
    else:
        import boto3
        run(mode,boto3.Session(region_name=pre.r.REGION))
