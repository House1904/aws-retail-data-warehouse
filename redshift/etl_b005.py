"""Run the fixed negative DQ case. No Redshift, ledger writes or SQS consumption."""
import argparse
import json
from uuid import UUID
from .incremental_etl import Increment, ARN, RAW, VALID, r, require
from .reconcile_b004 import reconciled

COUNTS = dict(customer_visit=1, event=1, sales=1, sales_detail=3, weather_store=1)
QUARANTINE = 'ws-retail-quarantine-' + r.ACCOUNT
REF, = [entry for entry in r.REFS if entry['batch']=='B005']
ERRORS = REF['errors']
require(REF['expected']=='QUARANTINE' and REF['rows']==7 and len(ERRORS)==5,'Check B005 reference')


def check_ledger(row):
    require(reconciled(row),'Expected B001 through B004 committed')


def check_outputs(s3, report_key=None):
    for bucket in (VALID, QUARANTINE):
        page = s3.list_objects_v2(Bucket=bucket,Prefix='reports/B005/',MaxKeys=2)
        expected = [report_key] if bucket==QUARANTINE and report_key else []
        require(not page.get('IsTruncated') and [o['Key'] for o in page.get('Contents',[])]==expected,
                'Unexpected B005 reports in '+bucket)
    for t in r.wh.SRC:
        prefix = f'tables/{t}/batch_partition=B005/'
        page = s3.list_objects_v2(Bucket=VALID,Prefix=prefix,MaxKeys=1)
        require(not page.get('Contents'),'Unexpected validated output '+prefix)


class QuarantineCase(Increment):
    supported = ('B005',)

    def verify(self,s3,result):
        require(result['stateMachineArn']==ARN and result['executionArn']==self.execution
                and result['status']=='SUCCEEDED','Unexpected execution')
        event=json.loads(result['input'])
        version=event['version_id']
        require(event==self.payload(version),'Unexpected workflow input')
        out=json.loads(result['output'])
        v,q,run=out['validation'],out['quality'],out['etl']['run']
        require(str(UUID(run))==run,'Invalid run ID')
        require((v['state'],v['batch_id'],v['manifest_version'],v['manifest_sha256'],
                 v['file_count'],v['source_rows'],v['profile'])==
                ('VALIDATED','B005',version,self.sha,5,7,'incremental'),'Unexpected validation')
        key=f'reports/B005/{run}.json'
        require(q==dict(state='QUARANTINED',batch_id='B005',rows=7,file_count=0,error_count=5,
                        report_bucket=QUARANTINE,report_key=key,run=run),'Unexpected quality '+str(q))
        check_outputs(s3,key)
        obj=s3.get_object(Bucket=QUARANTINE,Key=key)
        with obj['Body'] as body:
            data=body.read(65537)
        require(len(data)==obj['ContentLength']<=65536,'Invalid report size')
        report=json.loads(data)
        require(report==dict(batch_id='B005',run=run,manifest_version=version,sha256=self.sha,
                             state='QUARANTINED',rows=7,files=[],errors=ERRORS),'B005 report mismatch')
        print(json.dumps(q,indent=2))
        for table,line,reason in report['errors']:
            print(table,line,reason)
        print('ETL_B005_QUARANTINE_OK')
        return report


job=QuarantineCase('B005',COUNTS)
SHA,EXEC=job.sha,job.execution
payload,verify=job.payload,job.verify


def preview(session):
    check_outputs(session.client('s3'))
    return job.preview(session,check_ledger)


def run(session,action):
    return job.run(session,action,preview)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['preview','start','status'])
    args=parser.parse_args()
    import boto3
    run(boto3.Session(region_name=r.REGION),args.action)
