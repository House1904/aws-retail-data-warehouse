"""SigV4 HTTP client, using CloudShell credentials. Never log signed URLs."""
import argparse,json,re,sys
from pathlib import Path
from urllib.parse import urlsplit
import batches

def run():
    import boto3
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.httpsession import URLLib3Session
    p=argparse.ArgumentParser()
    p.add_argument('action',choices=['upload','complete'])
    p.add_argument('--api',required=True)
    p.add_argument('--root',type=Path,default=Path('data/demo'))
    p.add_argument('--batch',choices=['B00'+str(i) for i in range(1,6)],default='B001')
    a=p.parse_args()
    api=a.api.rstrip('/')
    batches.require(re.fullmatch(r'https://[a-z0-9]+\.execute-api\.ap-southeast-1\.amazonaws\.com',api),'Check ApiUrl')
    batches.inspect(a.root,int(a.batch[1:]))
    raw=a.root/'raw'
    blob=(raw/a.batch/'manifest.json').read_bytes()
    m=json.loads(blob)
    allowed={x['key']:x['sha256'] for x in m['files']}
    http=URLLib3Session(timeout=40)
    credentials=boto3.Session().get_credentials().get_frozen_credentials()
    def post(op):
        req=AWSRequest(method='POST',url=api+'/batches/'+op,data=blob,headers={'Content-Type':'application/json'})
        SigV4Auth(credentials,'execute-api','ap-southeast-1').add_auth(req)
        resp=http.send(req.prepare())
        if resp.status_code!=200:
            sys.exit(f'API {resp.status_code}: {resp.text[:300]}')
        return json.loads(resp.content)
    if a.action=='complete':
        print(post('complete'))
        return
    res=post('init')
    if res['state']=='ALREADY_COMPLETE':
        print('ALREADY_COMPLETE');return
    for item in res['uploads']:
        key=item['key']
        host=urlsplit(item['url'])
        batches.require(key in allowed and host.scheme=='https' and
            re.fullmatch(r'ws-retail-raw-[0-9]{12}\.s3[.-]ap-southeast-1\.amazonaws\.com',host.netloc),'Unexpected destination')
        data=(raw/key).read_bytes()
        batches.require(batches.digest(data)==allowed[key],'File changed')
        req=AWSRequest(method='PUT',url=item['url'],data=data,headers=item['headers'])
        result=http.send(req.prepare())
        if result.status_code!=200:
            sys.exit(f'PUT {key}: HTTP {result.status_code}. Retry upload to resume.')
        print('PUT',key,result.status_code)
    check=post('init')
    batches.require(not check.get('uploads'),'Some uploads are missing')
    print(a.batch,len(allowed),'files verified. No complete call sent.')
if __name__=='__main__':
    try:run()
    except Exception as e:
        sys.exit('Upload stopped: '+type(e).__name__+'. Check credentials, endpoint, demo and boto3.')
