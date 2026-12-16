"""Workshop API v1. The template embeds APPROVED (canonical manifest hashes)."""
import base64
import hashlib
import json
import os

def response(code, **fields):
    return {'statusCode':code,'headers':{'content-type':'application/json','cache-control':'no-store'},
            'body':json.dumps(fields)}

def status(err):
    return getattr(err,'response',{}).get('ResponseMetadata',{}).get('HTTPStatusCode')

def head(s3,bucket,key):
    try:
        return s3.head_object(Bucket=bucket,Key=key,ChecksumMode='ENABLED')
    except Exception as err:
        if status(err)==404:
            return None
        raise

def checksum(raw):
    return base64.b64encode(raw).decode('ascii')

def process(s3,bucket,route,manifest,approved):
    if route not in ('POST /batches/init','POST /batches/complete'):
        return response(404,error='unknown route')
    if not isinstance(manifest,dict) or not isinstance(manifest.get('batch_id'),str):
        return response(400,error='invalid batch')
    batch=manifest['batch_id']
    blob=(json.dumps(manifest,sort_keys=True,indent=2)+'\n').encode()
    sha=hashlib.sha256(blob)
    if approved.get(batch)!=sha.hexdigest():
        return response(409,error='manifest outside approved demo or changed')
    key=batch+'/manifest.json'
    def existing(obj):
        if obj and obj.get('ChecksumSHA256')==checksum(sha.digest()):
            return response(200,state='ALREADY_COMPLETE',batch=batch)
        return response(409,error='manifest conflict')
    current=head(s3,bucket,key)
    if current:
        return existing(current)
    pending=[]
    for entry in manifest['files']:
        name=entry['key']
        expected=checksum(bytes.fromhex(entry['sha256']))
        obj=head(s3,bucket,name)
        if obj:
            if obj['ContentLength']!=entry['bytes'] or obj.get('ChecksumSHA256')!=expected:
                return response(409,error='object conflict',key=name)
            continue
        if route.endswith('/complete'):
            return response(409,error='missing object',key=name)
        url=s3.generate_presigned_url('put_object',Params=dict(Bucket=bucket,Key=name,
            ChecksumSHA256=expected,IfNoneMatch='*',ContentType='text/csv'),
            ExpiresIn=900,HttpMethod='PUT')
        pending.append(dict(key=name,url=url,headers={'Content-Type':'text/csv',
            'If-None-Match':'*','x-amz-checksum-sha256':expected}))
    if route.endswith('/init'):
        return response(200,state='UPLOAD',uploads=pending,batch=batch)
    try:
        s3.put_object(Bucket=bucket,Key=key,Body=blob,ContentType='application/json',
                      ChecksumSHA256=checksum(sha.digest()),IfNoneMatch='*')
    except Exception as err:
        if status(err)==412:
            return existing(head(s3,bucket,key))
        raise
    return response(200,state='COMPLETE',batch=batch,manifest_sha256=sha.hexdigest())

def handler(event,context):
    import boto3
    from botocore.config import Config
    body=event.get('body') or ''
    if len(body)>32768:
        return response(413,error='payload too large')
    try:
        if event.get('isBase64Encoded'):
            body=base64.b64decode(body,validate=True)
        manifest=json.loads(body)
    except (ValueError,RecursionError):
        return response(400,error='invalid JSON')
    client=boto3.client('s3',region_name=os.environ['AWS_REGION'],
        endpoint_url='https://s3.ap-southeast-1.amazonaws.com',
        config=Config(signature_version='s3v4',s3={'addressing_style':'virtual'},
                      retries={'total_max_attempts':2},connect_timeout=2,read_timeout=3))
    try:
        return process(client,os.environ['RAW_BUCKET'],event.get('routeKey',''),manifest,APPROVED)
    except Exception as err:
        print(context.aws_request_id,type(err).__name__,status(err))
        return response(502,error='storage error',request_id=context.aws_request_id)
