"""Generate the Phase 10.14 deployment template from the 10.13 baseline."""
import json
from infrastructure import build_workflow as base
from redshift import warehouse_b001, etl_b002, etl_b003, etl_b004
from redshift.reconcile_b001 import APPROVED

COUNTS = dict(B001=warehouse_b001.SRC, B002=etl_b002.COUNTS,
              B003=etl_b003.COUNTS, B004=etl_b004.COUNTS)
EXPECTED = {b: [APPROVED[b], values] for b, values in COUNTS.items()}
NAME = 'stage-replay-b004-v2'
PATH = base.ROOT/'infrastructure/workflow_staging.json'


def generate():
    doc = base.generate()
    res = doc['Resources']
    reader = res['Reader']['Properties']
    reader['Handler'] = 'index.staging_handler'
    reader['Timeout'] = 90
    reader['MemorySize'] = 256
    reader['Code']['ZipFile'] += ('\nSTAGE_EXPECTED = '+repr(EXPECTED)+'\n'
                                  +base.read('lambdas/stage_manifest.py'))
    grants = res['ReaderRole']['Properties']['Policies'][0]['PolicyDocument']['Statement']
    prefix = 'arn:aws:s3:::ws-retail-validated-${AWS::AccountId}/tables/'
    objects = [{'Fn::Sub': prefix+f'_copy/{b}/*/*.json'} for b in COUNTS]
    parts = [{'Fn::Sub': prefix+f'*/batch_partition={b}/run=*/part-00000.parquet'} for b in COUNTS]
    grants.extend([dict(Effect='Allow', Action='s3:GetObject', Resource=objects+parts),
                   dict(Effect='Allow', Action='s3:PutObject', Resource=objects,
                        Condition={'StringEquals': {'s3:if-none-match':'*'}})])
    props = res['Workflow']['Properties']
    flow = json.loads(props['DefinitionString'])
    states = flow['States']
    route = states['CheckDataQuality']['Choices'][0]
    assert route['StringEquals']=='VALIDATED' and route['Next']=='ETLPassed'
    route['Next'] = 'PrepareStage'
    states['RouteIdentity']['Choices'].append({'And':[
        {'Variable':'$$.Execution.Name','StringEquals':NAME},
        {'Variable':'$.stage_replay','IsPresent':True},
        {'Variable':'$.stage_replay','StringEquals':base.COPY_RUN},
        {'Variable':'$.batch_id','IsPresent':False}], 'Next':'ReplayEvidence'})
    states['ReplayEvidence'] = dict(Type='Pass', Parameters={
        'validation.$':'$.prior_validation', 'etl':dict(run=base.COPY_RUN)}, Next='PrepareStage')
    fragment = json.loads(base.read('step-functions/stage.asl.json'))
    if set(states).intersection(fragment):
        raise ValueError('Stage state collision')
    states.update(fragment)
    props['DefinitionString'] = json.dumps(flow, separators=(',',':'))
    return doc


def prior_stage():
    # Accept only the exact template deployed before the lock migration.
    return json.loads(json.dumps(generate()).replace(NAME, 'stage-replay-b004-v1')
                      .replace('stage-v2-{}', 'stage-{}'))


if __name__ == '__main__':
    PATH.write_bytes((json.dumps(generate(), indent=2)+'\n').encode())
