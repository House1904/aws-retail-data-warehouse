"""CloudShell integration test. No SQS calls, no production state writes."""
import json
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from lambdas.batch_state import Ledger


def exercise(table, key):
    refs = json.loads((ROOT/'tests/batch-reference.json').read_text())['batches']
    approved = {b['batch']: b['manifest_sha256'] for b in refs}
    db = Ledger(table, key, approved)

    def expect(batch, result, digest=None):
        actual = db.claim(batch, digest or approved[batch], key)
        if actual != result:
            raise RuntimeError(f'{batch} expected {result}, got {actual}')
        print(batch, result)

    expect('B002', 'WAIT')
    expect('B001', 'CLAIMED')
    expect('B001', 'BUSY')
    expect('B002', 'WAIT')
    db.finish('B001', key, 'COMMITTED')
    expect('B001', 'REPLAY')
    expect('B001', 'CONFLICT', '0'*64)
    for batch in ('B002', 'B003', 'B004'):
        expect(batch, 'CLAIMED')
        db.finish(batch, key, 'COMMITTED')
    expect('B005', 'CLAIMED')
    db.finish('B005', key, 'QUARANTINED')
    expect('B005', 'QUARANTINED')
    row = db.read()
    if row['committed'] != 4 or row['rev'] != 10:
        raise RuntimeError('unexpected final state')
    print('SIMULATED committed=4, B005=QUARANTINED')


def run(table):
    key = 'PROBE#STATE#' + uuid.uuid4().hex
    print('Test key:', key)
    if table.get_item(Key={'pk': key}, ConsistentRead=True).get('Item'):
        raise RuntimeError('unexpected key collision')
    try:
        exercise(table, key)
    finally:
        table.delete_item(Key={'pk': key},
            ConditionExpression='attribute_not_exists(pk) OR #b.#first.#o = :owner',
            ExpressionAttributeNames={'#b': 'batches', '#first': 'B001', '#o': 'owner'},
            ExpressionAttributeValues={':owner': key})
    if table.get_item(Key={'pk': key}, ConsistentRead=True).get('Item'):
        raise RuntimeError('cleanup failed')
    print('STATE_PROBE_OK')


if __name__ == '__main__':
    import boto3
    run(boto3.resource('dynamodb', region_name='ap-southeast-1').Table('ws-retail-control'))
