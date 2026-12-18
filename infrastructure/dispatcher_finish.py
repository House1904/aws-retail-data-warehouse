"""Review the paused code-only dispatcher update and check deployed audit behavior."""
import argparse
import copy
import hashlib
import json
from . import build_dispatcher as build, dispatch_preflight as pre
from redshift.reconcile_b001 import require

STACK='ws-retail-dispatcher'
PRIOR='49f9ecd1cd6ff11be017a7d4d04cec36c410f72536405edddf62030d56bc1157'


def local():
    doc=build.generate()
    path=build.ROOT/'infrastructure/dispatcher.json'
    require(json.loads(path.read_text(encoding='utf8'))==doc and len(path.read_bytes())<=51200,
            'Rebuild dispatcher.json')
    resources=doc['Resources']
    require(resources['Schedule']['Properties']['State']=='DISABLED' and
            resources['Dispatcher']['Properties']['Environment']['Variables']['MODE']=='PAUSED',
            'Not a paused deployment')
    return doc


def compare(current,proposed):
    def split(doc):
        obj=copy.deepcopy(doc)
        source=obj['Resources']['Dispatcher']['Properties']['Code'].pop('ZipFile')
        return obj,hashlib.sha256(source.encode()).hexdigest()
    old,old_hash=split(current)
    new,new_hash=split(proposed)
    require(old==new and old_hash in (PRIOR,new_hash),'Unexpected dispatcher baseline or non-code changes')
    return old_hash==new_hash


def run(mode,session=None):
    require(mode in ('plan','preview','verify'),'Unknown mode')
    proposed=local()
    print('DISPATCH_FINISH_PLAN_OK PAUSED DISABLED')
    if mode=='plan':
        return
    pre.check(session)
    cf=session.client('cloudformation')
    require(cf.describe_stacks(StackName=STACK)['Stacks'][0]['StackStatus']=='UPDATE_COMPLETE',
            'Check dispatcher stack')
    current=cf.get_template(StackName=STACK,TemplateStage='Original')['TemplateBody']
    deployed=compare(json.loads(current) if isinstance(current,str) else current,proposed)
    print('DISPATCH_FINISH_TEMPLATE','DEPLOYED' if deployed else 'UPDATE_REQUIRED')
    if mode=='preview':
        print('DISPATCH_FINISH_PREVIEW_OK')
        return
    require(deployed,'Deploy reviewed template before verify')
    client=session.client('lambda')
    cfg=client.get_function_configuration(FunctionName=STACK)
    require(cfg['State']=='Active' and cfg['LastUpdateStatus']=='Successful','Wait for Lambda')
    result=client.invoke(FunctionName=STACK,InvocationType='RequestResponse',Payload=b'{"action":"audit"}')
    require(result['StatusCode']==200 and not result.get('FunctionError'),'Audit failed')
    data=json.loads(result['Payload'].read())
    require(data==dict(state='AUDIT_COMPLETE',revision=5,committed=4,ready=0,decisions=pre.EXPECTED),
            'Unexpected audit response')
    print(json.dumps(data,sort_keys=True))
    pre.check(session)
    print('DISPATCH_FINISH_VERIFY_OK')


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('mode',choices=['plan','preview','verify'])
    mode=parser.parse_args().mode
    session=None
    if mode!='plan':
        import boto3
        session=boto3.Session(region_name=pre.r.REGION)
    run(mode,session)
