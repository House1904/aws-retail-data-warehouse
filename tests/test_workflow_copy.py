import json
import unittest
from unittest.mock import Mock, patch
from infrastructure import workflow_copy as c

USER = 'IAMR:ws-retail-workflow-WorkflowRole-abc'


def report():
    return dict(batch_id='B004', run=c.RUN, files=[
        dict(table=t, key=f'tables/{t}/batch_partition=B004/run={c.RUN}/part-00000.parquet',
             rows=1, bytes=n) for t,n in zip(c.ci.base.TABLES, (2524,2560,2080))])


class WorkflowCopyTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.api = self.session.client.return_value
        self.api.start_execution.return_value = {'executionArn': c.EXECUTION}
        self.api.describe_execution.return_value = dict(status='SUCCEEDED', input=c.PAYLOAD,
            output=json.dumps(dict(state='TEMP_COPY_MATCH', status='FINISHED', run=c.RUN,
                                   database='retail', statement_id='id')))
        for obj, method, value in [(c.call,'prepare',True),(c.ci.access.p,'targets',{c.ci.access.p.MAIN:USER}),
            (c.ci,'copy_role','arn'), (c.ci,'privileges',True), (c.ci.base.db,'connection',{}),
            (c.ci.base,'sources',report()), (c.ci.base.history,'verify_storage',None),
            (c.ci.base.dispatch_preflight,'check',None)]:
            ctx = patch.object(obj, method, return_value=value)
            ctx.start()
            self.addCleanup(ctx.stop)
        ctx = patch('builtins.print')
        ctx.start()
        self.addCleanup(ctx.stop)

    def test_fixed_sql(self):
        c.check_sql(report(), USER)
        states = json.loads(c.build.definition())['States']
        task = states['SubmitCopyProbe']
        self.assertTrue(task['Resource'].endswith('redshiftdata:batchExecuteStatement'))
        sql = task['Parameters']['Sqls']
        self.assertEqual(sql[0], 'CALL ws_etl.sp_access_probe()')
        self.assertEqual(sum(s.startswith('COPY ws_identity_') for s in sql), 3)
        for forbidden in ('SET LOCAL','stg.', 'audit.', 'dw.', 'GRANT ', 'SecretArn', 'Sqls.$'):
            self.assertNotIn(forbidden, json.dumps(task))
        self.assertEqual(states['CheckCopyProbe']['Default'], 'CopyProbeFailed')

    def test_mismatched_manifest(self):
        r = report()
        r['files'][0]['bytes'] += 1
        with self.assertRaises(RuntimeError):
            c.check_sql(r, USER)

    def test_route_and_original(self):
        flow = json.loads(c.build.definition())
        route = flow['States']['RouteIdentity']['Choices'].pop()
        self.assertEqual(route['And'], [
            {'Variable':'$$.Execution.Name','StringEquals':c.NAME},
            {'Variable':'$.copy_probe','IsPresent':True},
            {'Variable':'$.copy_probe','StringEquals':c.RUN},
            {'Variable':'$.batch_id','IsPresent':False}])
        for name in json.loads(c.build.read('step-functions/copy_probe.asl.json'))['States']:
            del flow['States'][name]
        self.assertEqual(flow,json.loads(c.build.definition(include_copy=False)))

    def test_scope(self):
        role = c.build.generate()['Resources']['WorkflowRole']['Properties']
        statements = role['Policies'][0]['PolicyDocument']['Statement']
        self.assertEqual([s['Resource'] for s in statements if 'redshift-data:BatchExecuteStatement'
                          in s['Action']], [{'Ref':'WorkgroupArn'}])

    def test_preview(self):
        c.call.prepare.return_value = False
        c.run(self.session, 'preview')
        self.api.start_execution.assert_not_called()
        c.ci.base.history.verify_storage.assert_not_called()

    def test_block_early_start(self):
        c.call.prepare.return_value = False
        with self.assertRaises(RuntimeError):
            c.run(self.session, 'start')
        self.api.start_execution.assert_not_called()

    def test_block_permissions(self):
        c.ci.privileges.return_value = False
        with self.assertRaises(RuntimeError):
            c.run(self.session, 'start')
        self.api.start_execution.assert_not_called()

    def test_start(self):
        c.run(self.session, 'start')
        self.api.start_execution.assert_called_once_with(stateMachineArn=c.call.w.ARN,
                                                         name=c.NAME,input=c.PAYLOAD)
        self.api.batch_execute_statement.assert_not_called()

    def test_status_verify(self):
        c.run(self.session, 'status')
        c.call.prepare.assert_not_called()
        c.run(self.session, 'verify')
        self.api.start_execution.assert_not_called()
        c.ci.base.history.verify_storage.assert_called_once()

    def test_reject_failed_or_unfinished(self):
        for state in ('RUNNING','FAILED'):
            self.api.describe_execution.return_value = {'status':state}
            with self.assertRaises(RuntimeError):
                c.run(self.session,'verify')
        c.call.prepare.assert_not_called()
