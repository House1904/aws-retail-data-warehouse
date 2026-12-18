"""Generate the commit workflow without altering the approved staging baseline."""
import json
from . import build_staging as stage
from redshift.reconcile_b001 import require

NAME='commit-replay-b004-v1'
RUN=stage.base.COPY_RUN
SHA=stage.EXPECTED['B004'][0]
PATH=stage.base.ROOT/'infrastructure/workflow_commit.json'


def generate():
    doc=stage.generate()
    resources=doc['Resources']
    code=resources['Reader']['Properties']['Code']
    original=f"event['execution'] == '{stage.NAME}'"
    require(code['ZipFile'].count(original)==1,'Review staging reader')
    code['ZipFile']=code['ZipFile'].replace(original,f"event['execution'] in {stage.NAME,NAME!r}")
    props=resources['Workflow']['Properties']
    flow=json.loads(props['DefinitionString'])
    states=flow['States']
    states['RouteIdentity']['Choices'].append({'And':[
        {'Variable':'$$.Execution.Name','StringEquals':NAME},
        {'Variable':'$.commit_replay','IsPresent':True},
        {'Variable':'$.commit_replay','StringEquals':RUN},
        {'Variable':'$.batch_id','IsPresent':False}], 'Next':'ReplayEvidence'})
    # Reject a replay that unexpectedly produced a write plan, even during a rolling update.
    states['PrepareStage']['Next']='CheckStageIntent'
    states['SubmitStage']['Parameters']['ClientToken.$']="States.Format('stage-c1-{}', $.stagePlan.run)"
    states['StageComplete']['Next']='SubmitCommit'
    fragment=json.loads(stage.base.read('step-functions/commit.asl.json'))
    require(not set(fragment).intersection(states),'Duplicate state')
    states.update(fragment)
    replay_names={'Or':[{'Variable':'$$.Execution.Name','StringEquals':n} for n in (NAME,stage.NAME)]}
    states['CheckStageIntent']={'Type':'Choice','Choices':[
        {'And':[replay_names,{'Variable':'$.stagePlan.intent','StringEquals':'verify'},
                {'Variable':'$.stagePlan.batch','StringEquals':'B004'},
                {'Variable':'$.stagePlan.run','StringEquals':RUN},
                {'Variable':'$.stagePlan.sha','StringEquals':SHA}], 'Next':'VerifyOnly'},
        {'And':[{'Not':replay_names},{'Variable':'$.stagePlan.intent','StringEquals':'stage'},
                {'Variable':'$.quality.state','IsPresent':True},
                {'Variable':'$.quality.state','StringEquals':'VALIDATED'},
                {'Variable':'$.stagePlan.batch','StringEqualsPath':'$.validation.batch_id'},
                {'Variable':'$.stagePlan.sha','StringEqualsPath':'$.validation.manifest_sha256'},
                {'Variable':'$.stagePlan.run','StringEqualsPath':'$.etl.run'}], 'Next':'CommitAllowed'}],
        'Default':'InvalidCommitIntent'}
    props['DefinitionString']=json.dumps(flow,separators=(',',':'))
    return doc


def render():
    raw=(json.dumps(generate(),indent=2)+'\n').encode()
    require(len(raw)<=51200,'Template too large')
    return raw


if __name__=='__main__':
    PATH.write_bytes(render())
