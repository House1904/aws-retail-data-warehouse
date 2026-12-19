# QuickSight private VPC connection

Use Singapore. Keep the dispatcher paused and the main schedule disabled.
This separate stack adds a QuickSight security group, one ingress rule on the
existing warehouse group, a service role and one VPC connection. It does not
create database users, execute SQL, or change the workgroup's public access.
The role can manage network interfaces in this region and account. Restrict
PassRole to the intended deployment operator. Do not use this role for SQL.

Run python3 -m infrastructure.bi_network plan and preview. The preview requires
a successful Enterprise subscription and a warehouse group without ingress.
Use the four PARAMETERS values exactly. Check that the VPC and selected subnets
belong to the expected workgroup. Use the following Bash commands in CloudShell
after setting VPC, WH_SG, SUBNET_A and SUBNET_B to those values.

```bash
export AWS_REGION=ap-southeast-1
export STACK_NAME=ws-retail-bi-network
export CHANGE_SET=ws-bi-network-initial
aws cloudformation validate-template --template-body file://infrastructure/bi_network.json --region "$AWS_REGION"
aws cloudformation create-change-set --stack-name "$STACK_NAME" --change-set-name "$CHANGE_SET" --change-set-type CREATE --template-body file://infrastructure/bi_network.json --region "$AWS_REGION" --capabilities CAPABILITY_IAM --parameters "ParameterKey=VpcId,ParameterValue=${VPC:?}" "ParameterKey=WarehouseGroup,ParameterValue=${WH_SG:?}" "ParameterKey=SubnetA,ParameterValue=${SUBNET_A:?}" "ParameterKey=SubnetB,ParameterValue=${SUBNET_B:?}"
aws cloudformation wait change-set-create-complete --stack-name "$STACK_NAME" --change-set-name "$CHANGE_SET" --region "$AWS_REGION"
aws cloudformation describe-change-set --stack-name "$STACK_NAME" --change-set-name "$CHANGE_SET" --region "$AWS_REGION" --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType]' --output table
```

Review four adds and the parameter values before execution. Only after review:

```bash
aws cloudformation execute-change-set --stack-name ws-retail-bi-network --change-set-name ws-bi-network-initial --region ap-southeast-1
aws cloudformation wait stack-create-complete --stack-name ws-retail-bi-network --region ap-southeast-1
python3 -m infrastructure.bi_network verify
```

Stop on errors. Check CloudFormation events and QuickSight connection status
before retrying. A successful network check does not validate database access.
The QuickSight group accepts return TCP only from the warehouse group, as in
the AWS Redshift example. Redshift accepts only TCP 5439 from the QuickSight group.
https://docs.aws.amazon.com/quick/latest/userguide/configuring-security-groups-for-vpc-connection.html

After the demo, save evidence and remove dependent BI resources before deleting
the BI network stack. Verify warehouse ingress is empty again. Removing this
stack does not cancel the separate AWS Quick subscription.
