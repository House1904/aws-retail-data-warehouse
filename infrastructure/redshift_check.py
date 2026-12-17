"""No start before deployment. Validate target, limit and state machine on each start."""
import argparse
import json
from .build_redshift_check import ROOT, NAME, generate
from redshift import reconcile_b001 as r, setup_schema as db
from redshift.reconcile_b001 import require
from redshift.reconcile_b002 import controls


def preview(session):
    require(session.region_name==r.REGION and session.client('sts').get_caller_identity()['Account']==r.ACCOUNT,
            'Wrong account or region')
    row=controls(session)
    require(row and row.get('committed')==4 and row.get('rev')==5 and
            row['batches']['B005']['state']=='QUARANTINED','Check demo state')
    rs=session.client('redshift-serverless')
    db.connection(rs)  # existing workgroup, private access, limits; discard admin connection details
    arn=rs.get_workgroup(workgroupName=db.WG)['workgroup']['workgroupArn']
    require(arn.startswith(f'arn:aws:redshift-serverless:{r.REGION}:{r.ACCOUNT}:workgroup/'),'Wrong ARN')
    doc=generate()
    require(doc==json.loads((ROOT/'infrastructure/redshift_check.json').read_text()),'Rebuild template')
    definition=doc['Resources']['RedshiftCheck']['Properties']['DefinitionString']
    sf=session.client('stepfunctions')
    check=sf.validate_state_machine_definition(definition=definition,type='STANDARD')
    require(check['result']=='OK',str(check.get('diagnostics')))
    print('WORKGROUP_ARN',arn)
    print('REDSHIFT_CHECK_PREVIEW_OK')
    return sf,definition


def run(session,action):
    require(action in ('preview','start','status'),'Bad action')
    arn=f'arn:aws:states:{r.REGION}:{r.ACCOUNT}:stateMachine:{NAME}'
    name='identity-v1'
    execution=arn.replace(':stateMachine:',':execution:')+':'+name
    if action=='status':
        result=session.client('stepfunctions').describe_execution(executionArn=execution)
        print('CHECK_EXECUTION',result['status'])
        if result['status']=='RUNNING':
            return
        require(result['status']=='SUCCEEDED',str((result.get('error'),result.get('cause'))))
        data=json.loads(result['output'])
        require(data['state']=='REDSHIFT_CONNECTED' and data['database']==db.DB and data['db_user']
                and data['db_user'].lower()!='wsadmin','Check SQL identity')
        print(json.dumps(data,indent=2))
        return
    sf,definition=preview(session)
    if action=='start':
        machine=sf.describe_state_machine(stateMachineArn=arn)
        require(machine['status']=='ACTIVE' and machine['type']=='STANDARD'
                and json.loads(machine['definition'])==json.loads(definition),'Check deployed definition')
        print('CHECK_STARTED',sf.start_execution(stateMachineArn=arn,name=name,input='{}')['executionArn'])


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['preview','start','status'])
    import boto3
    run(boto3.Session(region_name=r.REGION),parser.parse_args().action)
