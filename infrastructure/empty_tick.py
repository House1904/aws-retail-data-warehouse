"""Phase 12B. Exercise the existing disposable activation stack on an empty queue."""
import argparse
from infrastructure import activation_gate as gate, activation_sandbox as box
from redshift.reconcile_b001 import require

KEY = 'PROBE#EMPTY#12B'
SEQUENCE = ['PAUSED','EMPTY','EMPTY','PAUSED']


def plan():
    gate.plan()
    box.plan()
    resources = box.template()['Resources']
    require(set(resources)=={'Consumer','Ledger','Logs','Queue','Role'}, 'Review sandbox')
    props = resources['Consumer']['Properties']
    require(props['Code']==gate.access.generate()['Resources']['Dispatcher']['Properties']['Code']
            and props['Environment']['Variables']['WORKFLOW_ARN']=='disabled-for-terminal-replay',
            'Sandbox must use dispatcher code with workflow disabled')
    print('EMPTY_TICK_PLAN_OK SANDBOX_ONLY NO_SCHEDULE NO_SEND')


def empty(db, sqs):
    box.counts(sqs,0)
    box.check(db,None)


def proof(db):
    return db.get_item(Key={'pk':KEY},ConsistentRead=True).get('Item')


def exercise(session, sid, db, sqs):
    cf = session.client('cloudformation')
    client = session.client('lambda')
    seen = []

    def tick(expected):
        box.tick(client,{'state':expected})
        empty(db,sqs)
        seen.append(expected)
        print('SANDBOX_TICK_OK',len(seen),expected,'NO_LOCK',flush=True)

    empty(db,sqs)
    require(proof(db) is None, 'Existing proof. Use verify.')
    tick('PAUSED')
    try:
        box.switch(cf,sid,'LIVE')
        require(box.deployed(session,'LIVE')==sid,'Sandbox replaced')
        empty(db,sqs)
        tick('EMPTY')
        tick('EMPTY')
    finally:
        box.rollback(session,sid)
    tick('PAUSED')
    require(seen==SEQUENCE,'Unexpected sequence')
    db.put_item(Item=dict(pk=KEY,stack_id=sid,states=seen),
                ConditionExpression='attribute_not_exists(pk)')


def run(action, session=None):
    require(action in ('plan','preview','probe','verify'),'Unsupported action')
    plan()
    if action=='plan':
        return
    gate.audit(session)
    if action=='preview':
        print('EMPTY_TICK_PREVIEW_OK CREATE PAUSED SANDBOX ONLY')
        return
    before = gate.access.a.snapshot(session)
    sid = box.deployed(session,'PAUSED')
    db = session.resource('dynamodb').Table(box.STACK)
    sqs = session.client('sqs')
    if action=='probe':
        exercise(session,sid,db,sqs)
    require(box.deployed(session,'PAUSED')==sid,'Unexpected sandbox')
    empty(db,sqs)
    require(proof(db)==dict(pk=KEY,stack_id=sid,states=SEQUENCE),'Missing proof for this stack')
    require(gate.access.a.snapshot(session)==before,'Main ledger changed')
    print('EMPTY_TICK_OK',action,'PAUSED EMPTY EMPTY PAUSED MAIN_UNCHANGED')


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','probe','verify'])
    mode = parser.parse_args().action
    aws = None
    if mode!='plan':
        import boto3
        aws = boto3.Session(region_name=gate.REGION)
    run(mode,aws)
