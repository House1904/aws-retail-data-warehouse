"""Generate a self-contained CloudFormation template without an artifact bucket."""
import json
from pathlib import Path
root=Path(__file__).resolve().parents[1]
def sub(s):return {'Fn::Sub':s}
def ref(s):return {'Ref':s}
def arn(s):return {'Fn::GetAtt':[s,'Arn']}
def allow(actions,resource):return dict(Effect='Allow',Action=actions,Resource=resource)
def policy(*statements):return dict(Version='2012-10-17',Statement=list(statements))
def generate():
    resources={}
    def add(name,typ,**props):
        resources[name]={'Type':'AWS::'+typ,'Properties':props}
    name='ws-retail-ingestion'
    bucket='ws-retail-raw-${AWS::AccountId}'
    raw='arn:aws:s3:::'+bucket
    api='arn:aws:execute-api:${AWS::Region}:${AWS::AccountId}:${Api}/$default/POST/batches/'
    approved={r['batch']:r['manifest_sha256'] for r in json.loads((root/'tests/batch-reference.json').read_text())['batches']}
    code='APPROVED = '+repr(approved)+'\n'+(root/'lambdas/ingestion.py').read_text(encoding='utf8')
    add('Logs','Logs::LogGroup',LogGroupName='/aws/lambda/'+name,RetentionInDays=7)
    add('Role','IAM::Role',RoleName=name+'-role',
        AssumeRolePolicyDocument=policy(dict(Effect='Allow',Principal={'Service':'lambda.amazonaws.com'},Action='sts:AssumeRole')),
        Policies=[dict(PolicyName='RawIngestion',PolicyDocument=policy(
            allow('s3:ListBucket',sub(raw)),
            allow(['s3:GetObject','s3:PutObject'],[sub(raw+'/'+b+'/*') for b in approved]),
            allow(['logs:CreateLogStream','logs:PutLogEvents'],arn('Logs'))))])
    add('Handler','Lambda::Function',FunctionName=name,Runtime='python3.13',MemorySize=256,Timeout=28,
        Handler='index.handler',Role=arn('Role'),Code={'ZipFile':code},Environment={'Variables':{'RAW_BUCKET':sub(bucket)}})
    add('Api','ApiGatewayV2::Api',Name='ws-retail-api',ProtocolType='HTTP')
    add('Integration','ApiGatewayV2::Integration',ApiId=ref('Api'),IntegrationType='AWS_PROXY',
        IntegrationUri=arn('Handler'),PayloadFormatVersion='2.0',TimeoutInMillis=29000)
    paths=['init','complete']
    for op in paths:
        add(op.title()+'Route','ApiGatewayV2::Route',ApiId=ref('Api'),RouteKey='POST /batches/'+op,
            AuthorizationType='AWS_IAM',Target=sub('integrations/${Integration}'))
        add(op.title()+'Permission','Lambda::Permission',FunctionName=ref('Handler'),Action='lambda:InvokeFunction',
            Principal='apigateway.amazonaws.com',SourceArn=sub(api+op))
    add('Stage','ApiGatewayV2::Stage',ApiId=ref('Api'),StageName='$default',AutoDeploy=True,
        DefaultRouteSettings={'ThrottlingRateLimit':3,'ThrottlingBurstLimit':5})
    resources['Stage']['DependsOn']=['InitRoute','CompleteRoute']
    add('InvokePolicy','IAM::Policy',Groups=['WS-Deployers'],PolicyName='WS-RetailInvoke',
        PolicyDocument=policy(allow('execute-api:Invoke',[sub(api+x) for x in paths])))
    return dict(AWSTemplateFormatVersion='2010-09-09',Resources=resources,
                Outputs={'ApiUrl':{'Value':{'Fn::GetAtt':['Api','ApiEndpoint']}}})
if __name__=='__main__':
    f=root/'infrastructure/ingestion.json'
    f.write_bytes((json.dumps(generate(),indent=2)+'\n').encode())
    print(f,len(f.read_bytes()),'bytes')
