"""Validate a trusted DescribeExecution response before closing a durable claim."""
import hashlib
import json
import re
from .dispatch_gate import classify

TOTALS = {'B001':(176124,11),'B002':(41773,5),'B003':(42248,5),'B004':(3,3),'B005':(7,5)}


def ensure(ok):
    if not ok:
        raise ValueError('Unexpected dispatch evidence')


def outcome(row,slot,found,approved,workflow,account):
    ensure(slot['phase']=='STARTED' and slot['workflow_arn']==workflow and slot['owner'])
    ensure(workflow==f'arn:aws:states:ap-southeast-1:{account}:stateMachine:ws-retail-workflow')
    batch=f"B{int(row['committed'])+1:03d}"
    ensure(batch in TOTALS and row['rev']>=1 and row['pk']!=slot['pk'])
    expected_keys={f'B{i:03d}' for i in range(1,int(batch[1:])+1)}
    ensure(set(row['batches'])==expected_keys)
    for b in expected_keys-{batch}:
        previous=row['batches'][b]
        ensure(previous['state']=='COMMITTED' and previous['sha256']==approved[b])
    entry=row['batches'][batch]
    sha=approved[batch]
    version=entry['manifest_version']
    ensure(entry['state']=='IN_PROGRESS' and entry['owner']==slot['owner'] and entry['sha256']==sha)
    ensure(isinstance(version,str) and version.strip() not in ('','null'))
    name='ws-'+batch+'-'+sha
    arn=workflow.replace(':stateMachine:',':execution:')+':'+name
    event=dict(batch_id=batch,sequence_no=int(batch[1:]),key=batch+'/manifest.json',
               bucket='ws-retail-raw-'+account,version_id=version,expected_sha256=sha,
               owner=slot['owner'],execution_name=name)
    ensure(slot['execution_name']==found['name']==name and slot['execution_arn']==found['executionArn']==arn)
    ensure(found['stateMachineArn']==workflow and found['status']=='SUCCEEDED')
    ensure(slot['payload_json']==found['input']==json.dumps(event,sort_keys=True,separators=(',',':')))
    out=json.loads(found['output'])
    ensure(all(out.get(k)==v for k,v in event.items()))
    validation,quality=out['validation'],out['quality']
    run=out['etl']['run']
    ensure(re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}',run))
    rows,files=TOTALS[batch]
    ensure(validation['state']=='VALIDATED' and validation['manifest_sha256']==sha
           and validation['manifest_version']==version and validation['batch_id']==batch
           and validation['source_rows']==rows and validation['file_count']==files)
    ensure(quality['batch_id']==batch and quality['run']==run and quality['rows']==rows
           and quality['report_key']==f'reports/{batch}/{run}.json')
    rejected=batch=='B005'
    zone='quarantine' if rejected else 'validated'
    ensure(quality['report_bucket']==f'ws-retail-{zone}-{account}')
    final=dict(entry,execution_arn=arn,run=run,report_bucket=quality['report_bucket'],
               report_key=quality['report_key'],error_count=quality['error_count'])
    if rejected:
        ensure(quality['state']=='QUARANTINED' and quality['file_count']==0 and quality['error_count']==5)
        ensure(not any(k in out for k in ('stagePlan','staging','warehouse','commitResult','commitIntent')))
        final['state']='QUARANTINED'
    else:
        ensure(quality['state']=='VALIDATED' and quality['error_count']==0 and quality['file_count']==files)
        plan=out['stagePlan']
        ensure(plan['batch']==batch and plan['run']==run and plan['sha']==sha and plan['intent']=='stage')
        ensure(out['warehouse']['intent']==out['commitIntent']=='commit')
        for key,prefix,state in [('staging','stage','STAGE_VERIFIED'),('warehouse','commit','WAREHOUSE_CONFIRMED')]:
            item=out[key]
            result=out[prefix+'Result']
            ensure(item['state']==state and item['batch']==batch and item['run']==run)
            ensure(result['Status']=='FINISHED' and result['Id'] and result['Id']==item['statement_id']==out[prefix+'Query']['id'])
        ensure(out['stageQuery']['id']!=out['commitQuery']['id'])
        final.update(state='COMMITTED',statement_id=out['commitQuery']['id'])
    return dict(row,rev=row['rev']+1,committed=row['committed']+int(not rejected),
                batches=dict(row['batches'],**{batch:final}))


def finish_request(table,row,slot,after,encode):
    # Compare both snapshots in a single transaction. Never release a newer owner's lock.
    def item(op,obj,attrs):
        names={'#k'+str(i):k for i,k in enumerate(attrs)}
        values={':v'+str(i):encode(obj[k]) for i,k in enumerate(attrs)}
        spec=dict(TableName=table,ExpressionAttributeNames=names,ExpressionAttributeValues=values,
                  ConditionExpression=' AND '.join(f'#k{i}=:v{i}' for i in range(len(attrs))))
        if op=='Put':
            spec['Item']=encode(after)['M']
        else:
            spec['Key']={'pk':encode(obj['pk'])}
        return {op:spec}
    ensure(row['pk']==after['pk'] and slot['pk']!=row['pk'] and after['rev']==row['rev']+1)
    items=[item('Put',row,['rev','committed','batches']),
           item('Delete',slot,['phase','owner','execution_name','execution_arn','workflow_arn','payload_json'])]
    token=hashlib.sha256(json.dumps(items,sort_keys=True).encode()).hexdigest()[:36]
    return dict(TransactItems=items,ClientRequestToken=token)


def acknowledge_terminal(sqs,url,receipt,row,approved,batch,version,blob):
    # Caller supplies a fresh, consistent ledger read and the currently received SQS handle.
    route=classify(row,approved,batch,version,blob)
    entry=row['batches'].get(batch,{})
    if not receipt or entry.get('manifest_version')!=version:
        return False
    if route=='REPLAY' and batch!='B005' and row['committed']>=int(batch[1:]):
        pass
    elif route=='QUARANTINED' and batch=='B005' and row['committed']==4 and entry.get('error_count')==5:
        pass
    else:
        return False
    sqs.delete_message(QueueUrl=url,ReceiptHandle=receipt)
    return True
