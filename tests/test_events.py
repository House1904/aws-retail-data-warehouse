import json
import unittest
from pathlib import Path

root = Path(__file__).resolve().parents[1]
resources = json.loads((root/'infrastructure/events.json').read_text())['Resources']


class EventTests(unittest.TestCase):
    def test_raw_events(self):
        buckets = json.loads((root/'infrastructure/storage.json').read_text())['Resources']
        enabled = [name for name, r in buckets.items() if r['Properties'].get(
            'NotificationConfiguration', {}).get('EventBridgeConfiguration', {}).get('EventBridgeEnabled')]
        self.assertEqual(enabled, ['Raw'])
        pattern = resources['ManifestRule']['Properties']['EventPattern']
        self.assertEqual(pattern['detail']['bucket']['name'], [buckets['Raw']['Properties']['BucketName']])
        self.assertEqual(pattern['detail-type'], ['Object Created'])
        self.assertEqual(pattern['source'], ['aws.s3'])

    def test_allowed_keys(self):
        batches = json.loads((root/'tests/batch-reference.json').read_text())['batches']
        keys = resources['ManifestRule']['Properties']['EventPattern']['detail']['object']['key']
        self.assertEqual(keys, [b['batch']+'/manifest.json' for b in batches])
        self.assertNotIn('B001/customer.csv', keys)

    def test_delivery(self):
        target = resources['ManifestRule']['Properties']['Targets'][0]
        queue = resources['ManifestQueue']['Properties']
        policy = resources['EventDeliveryPolicy']['Properties']['PolicyDocument']['Statement'][0]
        self.assertEqual(target['Arn'], {'Fn::GetAtt':['ManifestQueue','Arn']})
        self.assertEqual(target['DeadLetterConfig']['Arn'], queue['RedrivePolicy']['deadLetterTargetArn'])
        self.assertEqual(policy['Condition']['ArnEquals']['aws:SourceArn'], {'Fn::GetAtt':['ManifestRule','Arn']})
        self.assertEqual(policy['Action'], 'sqs:SendMessage')
        self.assertEqual(policy['Resource'], [target['Arn'], target['DeadLetterConfig']['Arn']])
        self.assertGreater(resources['DeadLetterQueue']['Properties']['MessageRetentionPeriod'],
                           queue['MessageRetentionPeriod'])
