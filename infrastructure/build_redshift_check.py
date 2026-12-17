"""Generate an isolated identity probe for the existing Serverless workgroup."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NAME = 'ws-retail-redshift-check'


def generate():
    definition = (ROOT/'step-functions/redshift_check.asl.json').read_text(encoding='utf8')
    json.loads(definition)
    trust = dict(Effect='Allow', Principal={'Service':'states.amazonaws.com'}, Action='sts:AssumeRole',
                 Condition={'StringEquals':{'aws:SourceAccount':{'Ref':'AWS::AccountId'}},
                            'ArnEquals':{'aws:SourceArn':{'Fn::Sub':
                                'arn:aws:states:${AWS::Region}:${AWS::AccountId}:stateMachine:'+NAME}}})
    grants = [
        dict(Effect='Allow', Action=['redshift-data:ExecuteStatement','redshift-serverless:GetCredentials'],
             Resource={'Ref':'WorkgroupArn'}),
        dict(Effect='Allow', Action=['redshift-data:DescribeStatement','redshift-data:GetStatementResult'],
             Resource='*',Condition={'StringEquals':{'aws:RequestedRegion':{'Ref':'AWS::Region'}}})
    ]
    role = dict(Type='AWS::IAM::Role',Properties=dict(
        AssumeRolePolicyDocument=dict(Version='2012-10-17',Statement=[trust]),
        Policies=[dict(PolicyName='IdentityCheck',PolicyDocument=dict(Version='2012-10-17',Statement=grants))]))
    machine = dict(Type='AWS::StepFunctions::StateMachine',Properties=dict(
        StateMachineName=NAME,StateMachineType='STANDARD',RoleArn={'Fn::GetAtt':['CheckRole','Arn']},
        DefinitionString=definition))
    return dict(AWSTemplateFormatVersion='2010-09-09',
                Parameters=dict(WorkgroupArn=dict(Type='String',AllowedPattern=
                    'arn:aws:redshift-serverless:ap-southeast-1:[0-9]{12}:workgroup/[a-f0-9-]{36}')),
                Resources=dict(CheckRole=role,RedshiftCheck=machine),
                Outputs=dict(CheckArn={'Value':{'Ref':'RedshiftCheck'}}))


if __name__=='__main__':
    (ROOT/'infrastructure/redshift_check.json').write_bytes((json.dumps(generate(),indent=2)+'\n').encode())
