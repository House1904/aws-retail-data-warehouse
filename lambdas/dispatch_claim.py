"""Prepare a durable handoff after the dispatcher owns a RESERVED slot."""
import hashlib
import json
from .dispatch_gate import classify


def prepare(row, slot_key, approved, batch, version, blob, bucket, owner):
    if not owner or not bucket or not slot_key or slot_key==row['pk']:
        raise ValueError('Invalid claim identity')
    route=classify(row,approved,batch,version,blob)
    if route!='READY':
        return route,None
    if row['rev']<1 or row['committed']!=int(batch[1:])-1 or batch in row['batches']:
        raise ValueError('Unexpected ledger')
    name='ws-'+batch+'-'+approved[batch]
    event=dict(batch_id=batch,sequence_no=int(batch[1:]),bucket=bucket,key=batch+'/manifest.json',
               version_id=version,expected_sha256=approved[batch],owner=owner,execution_name=name)
    entry=dict(state='IN_PROGRESS',owner=owner,sha256=approved[batch],manifest_version=version)
    return route,dict(key=row['pk'],slot=slot_key,rev=row['rev'],committed=row['committed'],
                      batch=batch,entry=entry,name=name,
                      payload=json.dumps(event,sort_keys=True,separators=(',',':')))


def request(table,plan,workflow=None):
    from boto3.dynamodb.types import TypeSerializer
    enc=TypeSerializer().serialize
    items=[
        {'Update':dict(TableName=table,Key={'pk':enc(plan['slot'])},
            ConditionExpression='#o=:owner AND #p=:reserved',
            UpdateExpression='SET #p=:starting, execution_name=:name, payload_json=:body',
            ExpressionAttributeNames={'#o':'owner','#p':'phase'},
            ExpressionAttributeValues={':owner':enc(plan['entry']['owner']),':reserved':enc('RESERVED'),
                ':starting':enc('STARTING'),':name':enc(plan['name']),':body':enc(plan['payload'])})},
        {'Update':dict(TableName=table,Key={'pk':enc(plan['key'])},
            ConditionExpression='#r=:rev AND #c=:prior AND attribute_not_exists(#b.#id)',
            UpdateExpression='SET #b.#id=:entry, #r=#r+:one',
            ExpressionAttributeNames={'#r':'rev','#c':'committed','#b':'batches','#id':plan['batch']},
            ExpressionAttributeValues={':rev':enc(plan['rev']),':prior':enc(plan['committed']),
                                       ':entry':enc(plan['entry']),':one':enc(1)})}]
    if workflow:
        slot=items[0]['Update']
        slot['UpdateExpression'] += ', workflow_arn=:wf'
        slot['ExpressionAttributeValues'][':wf']=enc(workflow)
    token=hashlib.sha256(json.dumps(items,sort_keys=True).encode()).hexdigest()[:36]
    return dict(TransactItems=items,ClientRequestToken=token)
