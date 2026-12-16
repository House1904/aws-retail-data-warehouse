"""Bootstrap the demo ledger from a verified B001 warehouse. No SQS operations."""
import argparse
import json
from lambdas.batch_state import decide
from lambdas.dispatcher import SLOT
from redshift import warehouse_b001 as wh

ACCOUNT = '472158500761'
REGION = 'ap-southeast-1'
TABLE = 'ws-retail-control'
KEY = 'STATE#PIPELINE'
NAME = 'ws-retail-dispatcher'
REFS = json.loads((wh.stage.ROOT/'tests/batch-reference.json').read_text())['batches']
APPROVED = {b['batch']: b['manifest_sha256'] for b in REFS}


def require(ok, msg):
    if not ok:
        raise RuntimeError(msg)


def seed():
    return dict(pk=KEY, rev=1, committed=1, batches={
        'B001': dict(state='COMMITTED', sha256=wh.SHA, owner='redshift-audit-bootstrap')
    })


def check(row):
    require(row.get('pk') == KEY and row.get('committed') == 1
            and row.get('rev', 0) >= 1 and set(row.get('batches', {})) == {'B001'},
            'Unexpected ledger, stop for review')
    require(decide(row, 'B001', wh.SHA, APPROVED) == 'REPLAY', 'B001 conflict')
    require(decide(row, 'B002', APPROVED['B002'], APPROVED) == 'READY', 'B002 blocked')


def paused(session):
    schedule = session.client('scheduler').get_schedule(Name=NAME)
    require(schedule['State']=='DISABLED', 'Scheduler must remain disabled')
    cfg = session.client('lambda').get_function_configuration(FunctionName=NAME)
    env = cfg['Environment']['Variables']
    require(env.get('MODE')=='PAUSED' and env.get('TABLE')==TABLE, 'Check dispatcher settings')


def read(client, key):
    from boto3.dynamodb.types import TypeDeserializer
    item = client.get_item(TableName=TABLE, Key={'pk':{'S':key}}, ConsistentRead=True)
    if 'Item' in item:
        return TypeDeserializer().deserialize({'M':item['Item']})


def initialize(client):
    from boto3.dynamodb.types import TypeSerializer
    item = TypeSerializer().serialize(seed())['M']
    client.transact_write_items(TransactItems=[
        {'ConditionCheck':dict(TableName=TABLE, Key={'pk':{'S':SLOT}},
                               ConditionExpression='attribute_not_exists(pk)')},
        {'Put':dict(TableName=TABLE, Item=item, ConditionExpression='attribute_not_exists(pk)')}
    ])


def run(action, session):
    require(action in ('preview','apply','verify'), 'Invalid command')
    require(session.region_name == REGION and
            session.client('sts').get_caller_identity()['Account']==ACCOUNT, 'Wrong AWS environment')
    paused(session)
    client = session.client('dynamodb')
    require(read(client,SLOT) is None, 'Pipeline lock present')
    row = read(client,KEY)
    if row is not None:
        check(row)
    elif action == 'verify':
        raise RuntimeError('Missing ledger')
    conn = wh.db.connection(session.client('redshift-serverless'))
    wh.run('verify', session.client('redshift-data'), conn)
    if row is None:
        check(seed())
        if action == 'preview':
            print('PLAN_CREATE', KEY, 'committed=1 B001=COMMITTED')
            print('RECONCILE_PREVIEW_OK')
            return
        paused(session)
        initialize(client)
        print('LEDGER_CREATED')
    else:
        print('LEDGER_ALREADY_SYNCED')
    final = read(client,KEY)
    require(final is not None, 'Ledger missing after check')
    check(final)
    print('B001 REPLAY')
    print('B002 READY')
    print('RECONCILE_PREVIEW_OK' if action=='preview' else 'RECONCILE_B001_OK')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['preview','apply','verify'])
    args = parser.parse_args()
    import boto3
    run(args.action,boto3.Session(region_name=REGION))
