import unittest
from unittest.mock import Mock, patch
from infrastructure import bi_readiness as bi


class BiTests(unittest.TestCase):
    def test_schema_and_history(self):
        bi.plan()

    @patch.object(bi,'paused')
    def test_inventory(self,paused):
        api=Mock()
        session=Mock(region_name=bi.REGION)
        session.client.return_value=api
        api.get_caller_identity.return_value={'Account':bi.ACCOUNT}
        w=dict(namespaceName=bi.schema.NS,status='AVAILABLE',publiclyAccessible=False,
               configParameters=[dict(parameterKey='require_ssl',parameterValue='true')],
               subnetIds=['sub'],securityGroupIds=['sg'],endpoint=dict(port=5439))
        api.get_workgroup.return_value={'workgroup':w}
        api.describe_security_groups.return_value=dict(SecurityGroups=[dict(VpcId='v',GroupId='sg',IpPermissions=[])])
        api.describe_subnets.return_value=dict(Subnets=[dict(VpcId='v',SubnetId='sub',AvailabilityZone='az',State='available',AvailableIpAddressCount=10)])
        api.describe_vpc_attribute.return_value=dict(EnableDnsSupport=dict(Value=True),EnableDnsHostnames=dict(Value=True))
        api.exceptions.ResourceNotFoundException=LookupError
        api.describe_account_subscription.side_effect=LookupError
        bi.inspect(session)
        api.create_account_subscription.assert_not_called()
        api.authorize_security_group_ingress.assert_not_called()
        api.execute_statement.assert_not_called()
        w['publiclyAccessible']=True
        with self.assertRaises(RuntimeError):
            bi.inspect(session)
