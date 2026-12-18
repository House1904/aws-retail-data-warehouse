import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import automation_readiness as a


class ReadinessTests(unittest.TestCase):
    def setUp(self):
        doc, flow = a.plan()
        self.session = Mock()
        clients = {name: Mock() for name in ('cloudformation','lambda','scheduler','iam','sqs','stepfunctions')}
        self.session.client.side_effect = clients.__getitem__
        cf = clients['cloudformation']
        cf.describe_stacks.return_value = dict(Stacks=[dict(StackStatus='UPDATE_COMPLETE')])
        cf.describe_stack_resource.side_effect = lambda **kw: dict(
            StackResourceDetail=dict(PhysicalResourceId=kw['LogicalResourceId']))
        cf.get_template.side_effect = lambda **kw: dict(
            TemplateBody=json.dumps(doc) if kw['StackName']==a.STACK else flow)
        self.cfg = dict(State='Active', LastUpdateStatus='Successful', FunctionArn=a.FN,
                        Role=a.ROLE+'DispatcherRole', Environment=dict(Variables=a.ENV.copy()),
                        Timeout=30, Runtime='python3.13', Handler='index.handler', MemorySize=256)
        clients['lambda'].get_function_configuration.return_value = self.cfg
        self.target = dict(Arn=a.FN, RoleArn=a.ROLE+'ScheduleRole', Input='{"action":"tick"}',
                           RetryPolicy=dict(MaximumRetryAttempts=0))
        clients['scheduler'].get_schedule.return_value = dict(State='DISABLED',
            ScheduleExpression='rate(1 minute)', FlexibleTimeWindow=dict(Mode='OFF'), Target=self.target)
        iam = clients['iam']
        iam.list_role_policies.return_value = dict(PolicyNames=['DispatcherRoleAccess'])
        iam.list_attached_role_policies.return_value = dict(AttachedPolicies=[])
        self.statements = doc['Resources']['DispatcherRole']['Properties']['Policies'][0]['PolicyDocument']['Statement']
        self.statements = json.loads(json.dumps(self.statements))
        for s in self.statements[:2]:
            s['Resource'] = f'arn:aws:dynamodb:{a.REGION}:{a.ACCOUNT}:table/{a.TABLE}'
        self.statements[2]['Resource'] = [f'arn:aws:s3:::{a.pre.RAW}/{b}/manifest.json' for b in a.pre.EXPECTED]
        self.statements[3]['Resource'] = f'arn:aws:logs:{a.REGION}:{a.ACCOUNT}:log-group:/aws/lambda/{a.STACK}:*'
        iam.get_role_policy.return_value = dict(PolicyDocument=dict(Statement=self.statements))
        self.redrive = dict(deadLetterTargetArn=a.QUEUE+'manifest-dlq', maxReceiveCount=5)
        sqs = clients['sqs']
        sqs.get_queue_url.side_effect = lambda **kw: dict(QueueUrl=kw['QueueName'][10:])
        def attrs(QueueUrl, AttributeNames):
            main = QueueUrl=='manifests'
            data = dict(QueueArn=a.QUEUE+QueueUrl, SqsManagedSseEnabled='true',
                        MessageRetentionPeriod='604800' if main else '1209600')
            if main:
                data.update(VisibilityTimeout='300', RedrivePolicy=json.dumps(self.redrive))
            return dict(Attributes=data)
        sqs.get_queue_attributes.side_effect = attrs
        definition = flow['Resources']['Workflow']['Properties']['DefinitionString']
        for key in ('Reader','Validator'):
            name = flow['Resources'][key]['Properties']['FunctionName']
            definition = definition.replace('${'+key+'Arn}', a.FN.rsplit(':',1)[0]+':'+name)
        self.machine = dict(definition=definition, roleArn=a.ROLE+'WorkflowRole', status='ACTIVE', type='STANDARD')
        clients['stepfunctions'].describe_state_machine.return_value = self.machine
        mock = patch.object(a,'snapshot',return_value={'rev':5})
        self.snapshot = mock.start()
        self.addCleanup(mock.stop)

    def test_paused(self):
        with patch('builtins.print') as output:
            a.audit(self.session)
            output.assert_called_with('AUTOMATION_READINESS_AUDIT_OK READ_ONLY LIVE_BLOCKED')
        self.assertEqual(self.snapshot.call_count,2)

    def blocked(self, reason):
        with self.assertRaisesRegex(RuntimeError, reason):
            a.audit(self.session)

    def test_lock_write(self):
        self.statements[0].pop('Condition')
        self.blocked('DispatcherRoleAccess')

    def test_extra_permissions(self):
        self.statements.append(dict(Effect='Allow', Action='sqs:*', Resource='*'))
        self.blocked('DispatcherRoleAccess')

    def test_scheduler(self):
        self.target['Arn'] += '-other'
        self.blocked('Scheduler')

    def test_live(self):
        self.cfg['Environment']['Variables']['MODE']='LIVE'
        self.blocked('Dispatcher configuration')

    def test_queue(self):
        self.redrive['deadLetterTargetArn']='other'
        self.blocked('Redrive')

    def test_definition(self):
        self.machine['definition']=self.machine['definition'].replace('SubmitCommit','Other')
        self.blocked('definition drift')

    def test_ledger(self):
        self.snapshot.side_effect=[{'rev':5},{'rev':6}]
        self.blocked('Ledger changed')
