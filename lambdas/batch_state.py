"""One bounded ledger for the five demo batches. No AWS imports required."""
import re


def decide(ledger, batch, digest, approved):
    if batch not in approved or not re.fullmatch(r'B00[1-5]', batch):
        raise ValueError('unknown batch')
    previous = ledger['batches'].get(batch)
    if digest != approved[batch] or (previous and previous['sha256'] != digest):
        return 'CONFLICT'
    if previous:
        return {'COMMITTED': 'REPLAY', 'IN_PROGRESS': 'BUSY',
                'QUARANTINED': 'QUARANTINED', 'FAILED': 'REVIEW'}[previous['state']]
    return 'READY' if int(batch[1:]) == ledger['committed'] + 1 else 'WAIT'


def conditional_failure(exc):
    return getattr(exc, 'response', {}).get('Error', {}).get('Code') == 'ConditionalCheckFailedException'


class Ledger:
    def __init__(self, table, key, approved):
        self.table, self.key, self.approved = table, key, approved

    def read(self):
        return self.table.get_item(Key={'pk': self.key}, ConsistentRead=True).get('Item')

    def claim(self, batch, digest, owner):
        if not owner:
            raise ValueError('missing owner')
        for _ in range(3):
            current = self.read()
            row = current or dict(pk=self.key, rev=0, committed=0, batches={})
            result = decide(row, batch, digest, self.approved)
            if result != 'READY':
                return result
            row['batches'][batch] = dict(sha256=digest, state='IN_PROGRESS', owner=owner)
            row['rev'] += 1
            options = dict(ConditionExpression='attribute_not_exists(pk)')
            if current:
                options = dict(ConditionExpression='#r = :old', ExpressionAttributeNames={'#r':'rev'},
                               ExpressionAttributeValues={':old': row['rev'] - 1})
            try:
                self.table.put_item(Item=row, **options)
                return 'CLAIMED'
            except Exception as exc:
                if not conditional_failure(exc):
                    raise
        raise RuntimeError('concurrent writes, retry later')

    def finish(self, batch, owner, outcome):
        """Caller must verify the warehouse audit before recording COMMITTED."""
        if outcome not in ('COMMITTED', 'QUARANTINED', 'FAILED'):
            raise ValueError('invalid outcome')
        row = self.read()
        entry = row['batches'][batch]
        if entry['owner'] != owner or entry['state'] != 'IN_PROGRESS':
            raise ValueError('owner or state mismatch')
        if int(batch[1:]) != row['committed'] + 1:
            raise ValueError('sequence mismatch')
        if outcome == 'COMMITTED':
            row['committed'] += 1
        entry['state'] = outcome
        row['rev'] += 1
        self.table.put_item(Item=row, ConditionExpression='#r = :old', ExpressionAttributeNames={'#r':'rev'},
                            ExpressionAttributeValues={':old': row['rev'] - 1})
