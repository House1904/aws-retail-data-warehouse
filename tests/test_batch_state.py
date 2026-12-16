import copy
import unittest
from unittest.mock import Mock
from probe_state import Ledger, run


class Collision(Exception):
    response = {'Error': {'Code': 'ConditionalCheckFailedException'}}


class Table:
    def __init__(self):
        self.rows = {}

    def get_item(self, Key, ConsistentRead):
        assert ConsistentRead
        row = self.rows.get(Key['pk'])
        return {'Item': copy.deepcopy(row)} if row else {}

    def put_item(self, Item, ConditionExpression, ExpressionAttributeValues=None, **kwargs):
        row = self.rows.get(Item['pk'])
        if ExpressionAttributeValues is None:
            if row:
                raise Collision()
        elif not row or row['rev'] != ExpressionAttributeValues[':old']:
            raise Collision()
        self.rows[Item['pk']] = copy.deepcopy(Item)

    def delete_item(self, Key, **options):
        assert Key['pk'].startswith('PROBE#STATE#')
        self.rows.pop(Key['pk'], None)


class StateTests(unittest.TestCase):
    def setUp(self):
        self.t = Table()
        self.db = Ledger(self.t, 'test', {'B001':'a', 'B002':'b'})

    def test_full_probe(self):
        with unittest.mock.patch('builtins.print'):
            run(self.t)
        self.assertFalse(self.t.rows)

    def test_wrong_owner(self):
        self.db.claim('B001', 'a', 'x')
        with self.assertRaises(ValueError):
            self.db.finish('B001', 'y', 'COMMITTED')
        self.assertEqual(self.db.read()['committed'], 0)

    def test_failed_blocks_sequence(self):
        self.db.claim('B001', 'a', 'x')
        self.db.finish('B001', 'x', 'FAILED')
        self.assertEqual(self.db.claim('B001', 'a', 'y'), 'REVIEW')
        self.assertEqual(self.db.claim('B002', 'b', 'y'), 'WAIT')

    def test_conflict_no_write(self):
        self.assertEqual(self.db.claim('B001', 'changed', 'x'), 'CONFLICT')
        self.assertFalse(self.t.rows)

    def test_racing_claim(self):
        write = self.t.put_item
        def race(**kwargs):
            item = copy.deepcopy(kwargs['Item'])
            item['batches']['B001']['owner'] = 'winner'
            write(Item=item, ConditionExpression='attribute_not_exists(pk)')
            raise Collision()
        self.t.put_item = Mock(side_effect=race)
        self.assertEqual(self.db.claim('B001','a','second'), 'BUSY')
        self.assertEqual(self.db.read()['batches']['B001']['owner'], 'winner')
