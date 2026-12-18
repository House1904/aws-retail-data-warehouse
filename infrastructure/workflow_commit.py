"""Review and replay the installed warehouse entry through the real state machine."""
import argparse
import json
from . import auto_stage as stage, auto_commit as commit, build_commit as build
from redshift.reconcile_b001 import REGION, require

ARN=stage.call.w.ARN
EXEC=ARN.replace(':stateMachine:',':execution:')+':'+build.NAME


def status(sf):
    run=sf.describe_execution(executionArn=EXEC)
    print('COMMIT_WORKFLOW_EXECUTION',run['status'])
    if run['status']=='RUNNING':
        return False
    require(run['status']=='SUCCEEDED',str((run.get('error'),run.get('cause'))))
    out=json.loads(run['output'])
    plan=out['stagePlan']
    require(plan['intent']==out['commitIntent']=='verify' and plan['batch']=='B004'
            and plan['run']==build.RUN and plan['sha']==build.SHA,'Replay identity mismatch')
    for key,prefix,label in [('staging','stage','STAGE_VERIFIED'),('warehouse','commit','WAREHOUSE_CONFIRMED')]:
        item=out[key]
        result=out[prefix+'Result']
        require(item['state']==label and item['batch']=='B004' and item['run']==build.RUN
                and result['Status']=='FINISHED' and item['statement_id']
                and item['statement_id']==out[prefix+'Query']['id']==result['Id'],'Incomplete '+key)
    require(out['warehouse']['intent']=='verify' and out['commitQuery']['id']!=out['stageQuery']['id']
            and 'glue' not in out,'Unexpected execution path')
    print(json.dumps(out['warehouse'],indent=2))
    print('WORKFLOW_COMMIT_REPLAY_OK')
    return True


def review(session,sf):
    proposed=build.generate()
    require(json.loads(build.PATH.read_text(encoding='utf-8'))==proposed,'Rebuild workflow_commit.json')
    cf=session.client('cloudformation')
    current=cf.get_template(StackName=stage.call.w.perms.MAIN,TemplateStage='Original')['TemplateBody']
    if isinstance(current,str):
        current=json.loads(current)
    require(current in (build.stage.generate(),proposed),'Unexpected deployed template')
    live=json.loads(sf.describe_state_machine(stateMachineArn=ARN)['definition'])
    require(live==json.loads(stage.call.w.resolved(current,live)),'Definition drift')
    check=sf.validate_state_machine_definition(definition=stage.call.w.resolved(proposed,live),type='STANDARD')
    require(check['result']=='OK',str(check.get('diagnostics')))
    print('COMMIT_WORKFLOW_TEMPLATE','DEPLOYED' if current==proposed else 'UPDATE_REQUIRED')
    return current==proposed


def run(session,action):
    require(action in ('preview','start','status','verify'),'Invalid action')
    sf=session.client('stepfunctions')
    if action=='status':
        return status(sf)
    if action=='verify':
        require(status(sf),'Wait for warehouse replay')
    deployed=review(session,sf)
    require(deployed or action=='preview','Deploy the reviewed template first')
    stage.run(session,'verify')
    api=session.client('redshift-data')
    conn=commit.db.connection(session.client('redshift-serverless'))
    require(commit.catalog(api,conn)==2,'Check warehouse procedures')
    if action=='preview':
        print('WORKFLOW_COMMIT_PREVIEW_OK')
    elif action=='start':
        prior=sf.describe_execution(executionArn=stage.EXEC)
        validation=json.loads(prior['output'])['validation']
        require(validation['batch_id']=='B004' and validation['manifest_sha256']==build.SHA
                and validation['state']=='VALIDATED','Invalid prior validation')
        payload={'commit_replay':build.RUN,'prior_validation':validation}
        result=sf.start_execution(stateMachineArn=ARN,name=build.NAME,input=json.dumps(payload))
        print('WORKFLOW_COMMIT_STARTED',result['executionArn'])
    else:
        print('WORKFLOW_COMMIT_VERIFY_OK')


if __name__=='__main__':
    import boto3
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['preview','start','status','verify'])
    run(boto3.Session(region_name=REGION),parser.parse_args().action)
