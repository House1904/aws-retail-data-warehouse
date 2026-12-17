"""Manual B002, B003 and B004 workflow helpers for the fixed workshop data."""
import hashlib
import json
from uuid import UUID

from lambdas.validator import fetch
from . import reconcile_b001 as r
from .reconcile_b001 import require

RAW = 'ws-retail-raw-' + r.ACCOUNT
VALID = 'ws-retail-validated-' + r.ACCOUNT
ARN = f'arn:aws:states:{r.REGION}:{r.ACCOUNT}:stateMachine:ws-retail-workflow'


def validated_bytes(s3, key, limit):
    obj = s3.get_object(Bucket=VALID, Key=key)
    with obj['Body'] as body:
        data = body.read(limit + 1)
    require(len(data) == obj['ContentLength'] <= limit, 'Bad object size '+key)
    return data


class Increment:
    supported = ('B002','B003','B004')

    def __init__(self, batch, counts):
        require(batch in self.supported, 'Unsupported batch')
        self.batch = batch
        self.counts = counts
        self.sha = r.APPROVED[batch]
        self.rows = sum(counts.values())
        self.name = f'ws-manual-{batch}-{self.sha}'
        self.execution = ARN.replace(':stateMachine:', ':execution:') + ':' + self.name

    def payload(self, version):
        require(isinstance(version,str) and version not in ('','null'), 'Missing manifest version')
        return dict(batch_id=self.batch, sequence_no=int(self.batch[1:]), bucket=RAW,
                    key=self.batch+'/manifest.json', version_id=version, expected_sha256=self.sha)

    def preview(self, session, check_ledger):
        r.paused(session)
        db = session.client('dynamodb')
        require(r.read(db,r.SLOT) is None, 'Pipeline busy')
        row = r.read(db,r.KEY)
        require(row is not None, 'Missing ledger')
        check_ledger(row)
        s3 = session.client('s3')
        for batch in ('B001',self.batch):
            blob, version = fetch(s3,RAW,batch+'/manifest.json',32768)
            require(hashlib.sha256(blob).hexdigest()==r.APPROVED[batch], 'Wrong manifest '+batch)
            manifest = json.loads(blob)
            require(manifest['batch_id']==batch and manifest['sequence_no']==int(batch[1:]),'Wrong batch')
            for entry in manifest['files']:
                data,_ = fetch(s3,RAW,entry['key'],entry['bytes'])
                require(hashlib.sha256(data).hexdigest()==entry['sha256'], 'Changed '+entry['key'])
        require(len(manifest['files'])==len(self.counts) and
                {f['key']:f['rows'] for f in manifest['files']} ==
                {self.batch+'/'+k+'.csv':v for k,v in self.counts.items()}, 'Unexpected files')
        for zone in ('validated','quarantine'):
            page=s3.list_objects_v2(Bucket='ws-retail-'+zone+'-'+r.ACCOUNT,
                                    Prefix='reports/'+self.batch+'/',MaxKeys=1)
            require(not page.get('Contents'), self.batch+' report exists. Use status.')
        print(self.batch+'_VERSION',version)
        print(self.batch+'_ETL_PREVIEW_OK',len(self.counts),'files',self.rows,'rows')
        return self.payload(version)

    def verify(self, s3, result):
        require(result['stateMachineArn']==ARN and result['executionArn']==self.execution
                and result['status']=='SUCCEEDED','Wrong or unsuccessful execution')
        event=json.loads(result['input'])
        require(event==self.payload(event['version_id']), 'Unexpected execution input')
        output=json.loads(result['output'])
        v,q,run=output['validation'],output['quality'],output['etl']['run']
        require(str(UUID(run))==run, 'Invalid run ID')
        require((v['state'],v['batch_id'],v['manifest_version'],v['manifest_sha256'],
                 v['file_count'],v['source_rows'])==('VALIDATED',self.batch,event['version_id'],
                 self.sha,len(self.counts),self.rows),'Unexpected validation')
        key=f'reports/{self.batch}/{run}.json'
        require(q==dict(state='VALIDATED',batch_id=self.batch,rows=self.rows,file_count=len(self.counts),
                        error_count=0,report_bucket=VALID,report_key=key,run=run),'Unexpected quality '+str(q))
        report=json.loads(validated_bytes(s3,key,65536))
        require((report['state'],report['batch_id'],report['run'],report['sha256'],report['manifest_version'],
                 report['rows'],report['errors'])==('VALIDATED',self.batch,run,self.sha,event['version_id'],
                 self.rows,[]),'Report mismatch')
        files=report['files']
        require(len(files)==len(self.counts) and {f['table']:f['rows'] for f in files}==self.counts,
                'Table counts mismatch')
        for f in files:
            path=f"tables/{f['table']}/batch_partition={self.batch}/run={run}/part-00000.parquet"
            require(f['key']==path and 8<=f['bytes']<=16777216,'Unexpected Parquet path or size')
            data=validated_bytes(s3,path,f['bytes'])
            require(len(data)==f['bytes'] and data[:4]==data[-4:]==b'PAR1'
                    and hashlib.sha256(data).hexdigest()==f['sha256'],'Bad file '+path)
        print(json.dumps(q,indent=2))
        print('ETL_'+self.batch+'_OK')
        return report

    def run(self, session, action, preview):
        require(action in ('preview','start','status'), 'Invalid action')
        require(session.region_name==r.REGION and session.client('sts').get_caller_identity()['Account']
                ==r.ACCOUNT,'Wrong account or region')
        sf=session.client('stepfunctions')
        if action=='status':
            result=sf.describe_execution(executionArn=self.execution)
            print(self.batch+'_EXECUTION',result['status'])
            if result['status']=='RUNNING':
                return
            require(result['status']=='SUCCEEDED',str((result.get('error'),result.get('cause'))))
            return self.verify(session.client('s3'),result)
        event=preview(session)
        if action=='start':
            print('Expected execution',self.execution,flush=True)
            response=sf.start_execution(stateMachineArn=ARN,name=self.name,input=json.dumps(event,sort_keys=True))
            print(self.batch+'_STARTED',response['executionArn'])
