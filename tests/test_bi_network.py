import unittest
from infrastructure import bi_network as b


def rule(peer,start=5439,end=5439):
    return [dict(IpProtocol='tcp',FromPort=start,ToPort=end,UserIdGroupPairs=[dict(GroupId=peer)])]


class NetworkTests(unittest.TestCase):
    def setUp(self):
        self.work=dict(securityGroupIds=['wh'],endpoint=dict(port=5439),
                       publiclyAccessible=False,subnetIds=['a','b','c'])
        self.group=dict(GroupId='wh',VpcId='v',IpPermissions=rule('qs'))
        self.nets=[dict(SubnetId=x,AvailabilityZone=x,VpcId='v',State='available',
                        AvailableIpAddressCount=10) for x in 'cba']
        self.params=b.parameters(self.work,self.group,self.nets)
        self.client=dict(GroupId='qs',VpcId='v',IpPermissions=rule('wh',0,65535),
                         IpPermissionsEgress=rule('wh'))
        self.conn=dict(Status='CREATION_SUCCESSFUL',AvailabilityStatus='AVAILABLE',
                       VPCId='v',RoleArn='role',SecurityGroupIds=['qs'],
                       NetworkInterfaces=[dict(SubnetId=k) for k in 'ba'])

    def check(self):
        b.verify(self.conn,self.params,dict(GroupId='qs',RoleArn='role'),self.group,self.client)

    def test_plan(self):
        b.plan()
        res=b.template()['Resources']
        self.assertEqual(len(res),4)
        self.assertEqual(res['WarehouseIngress']['Properties']['FromPort'],5439)
        self.assertEqual(res['Connection']['DependsOn'],'WarehouseIngress')
        self.assertNotIn('0.0.0.0/0',str(res))
        self.assertNotIn('::/0',str(res))

    def test_good(self):
        self.assertEqual([self.params['SubnetA'],self.params['SubnetB']],['a','b'])
        self.check()

    def test_public(self):
        with self.assertRaises(RuntimeError):
            b.parameters(dict(self.work,publiclyAccessible=True),self.group,self.nets)

    def test_vpc(self):
        with self.assertRaises(RuntimeError):
            b.parameters(self.work,dict(self.group,VpcId='other'),self.nets)

    def test_same_az(self):
        with self.assertRaises(RuntimeError):
            b.parameters(self.work,self.group,[dict(n,AvailabilityZone='a') for n in self.nets])

    def test_cidr(self):
        self.group['IpPermissions'][0]['IpRanges']=[dict(CidrIp='0.0.0.0/0')]
        with self.assertRaises(RuntimeError):
            self.check()

    def test_partial(self):
        self.conn['AvailabilityStatus']='PARTIALLY_AVAILABLE'
        with self.assertRaises(RuntimeError):
            self.check()

    def test_egress(self):
        self.client['IpPermissionsEgress']=rule('wh',0,65535)
        with self.assertRaises(RuntimeError):
            self.check()
