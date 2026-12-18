"""One-time version metadata repair for the paused five-batch demo."""
import argparse
from copy import deepcopy
from infrastructure import manifest_history as history
from infrastructure import dispatch_preflight as pre
from lambdas.dispatcher import encode_field
from redshift.reconcile_b001 import require

r = pre.r
PINNED = {
    'B001': 'nkrMXDkThGGJQ0tLmr1NvqUuOz7gp2OK',
    'B002': 'g7yjB6bYQxS5rxbOviCEjnrxD__OTl_c',
    'B003': 'D6Rkck7zgawytst3d6cLxXH7fUfHAeTB',
    'B004': '3.rT2uZf6nSuhH9xAs9K_g3SFqZSHixa',
}


def target(row):
    require(row and row['pk'] == r.KEY and row['rev'] == 5 and row['committed'] == 4
            and set(row['batches']) == set(pre.EXPECTED), 'Unexpected ledger')
    last = row['batches']['B005']
    require(last['state'] == 'QUARANTINED' and last['error_count'] == 5
            and last['sha256'] == r.APPROVED['B005'] and last.get('manifest_version'),
            'Check quarantine')
    after = deepcopy(row)
    missing = []
    for batch, version in PINNED.items():
        entry = after['batches'][batch]
        require(entry['state'] == 'COMMITTED' and entry['sha256'] == r.APPROVED[batch],
                batch+' conflict')
        if 'manifest_version' in entry:
            require(entry['manifest_version'] == version, batch+' version conflict')
        else:
            missing.append(batch)
            entry['manifest_version'] = version
    require(len(missing) in (0, 4), 'Partial backfill, review ledger')
    return after


def request(row, encode=encode_field):
    require(target(row) != row, 'Already populated')
    names = {'#b': 'batches', '#r': 'rev', '#c': 'committed', '#v': 'manifest_version'}
    values = {':before': encode(row['batches']), ':rev': encode(5), ':count': encode(4)}
    updates = []
    for batch, version in PINNED.items():
        names['#'+batch] = batch
        values[':'+batch] = encode(version)
        updates.append(f'#b.#{batch}.#v = :{batch}')
    lock = dict(TableName=r.TABLE, Key={'pk': encode(r.SLOT)},
                ConditionExpression='attribute_not_exists(pk)')
    update = dict(TableName=r.TABLE, Key={'pk': encode(r.KEY)},
                  ConditionExpression='#r = :rev AND #c = :count AND #b = :before',
                  ExpressionAttributeNames=names, ExpressionAttributeValues=values,
                  UpdateExpression='SET '+', '.join(updates))
    return [{'ConditionCheck': lock}, {'Update': update}]


def run(session, action):
    require(action in ('preview', 'apply', 'verify'), 'Invalid action')
    if action == 'apply':
        row, versions = history.audit(session)
        require(versions == PINNED, 'Evidence changed')
    else:
        pre.check(session)
        row = pre.controls(session)
    after = target(row)
    if action == 'preview':
        print('PLAN_ADD_VERSIONS B001 B002 B003 B004' if after != row else 'ALREADY_MATCHED')
        print('BACKFILL_PREVIEW_OK rev=5 committed=4')
        return
    if action == 'apply' and after != row:
        session.client('dynamodb').transact_write_items(TransactItems=request(row))
        print('VERSIONS_WRITTEN')
    else:
        require(row == after, 'Missing versions')
        print('VERSIONS_ALREADY_MATCHED')
    pre.check(session)
    require(pre.controls(session) == after, 'Review ledger after backfill')
    print('BACKFILL_'+action.upper()+'_OK rev=5 committed=4 B005=QUARANTINED')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['plan', 'preview', 'apply', 'verify'])
    args = parser.parse_args()
    print('BACKFILL_PLAN_OK 4 versions only')
    if args.action != 'plan':
        import boto3
        run(boto3.Session(region_name=r.REGION), args.action)
