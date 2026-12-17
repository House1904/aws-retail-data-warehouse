"""Pure routing check for the fixed workshop sequence. No message acknowledgments."""
import hashlib
import json
from .batch_state import decide


def classify(row, approved, batch, version, blob):
    if not isinstance(version,str) or version.strip() in ('','null'):
        raise ValueError('Missing S3 version')
    digest = hashlib.sha256(blob).hexdigest()
    if digest != approved.get(batch):
        return 'CONFLICT'
    doc = json.loads(blob)
    if doc.get('batch_id') != batch or doc.get('sequence_no') != int(batch[1:]):
        return 'CONFLICT'
    n = row['committed']
    entries = row['batches']
    if not 0 <= n <= len(approved):
        raise ValueError('Invalid checkpoint')
    for i in range(1,int(n)+1):
        key = f'B{i:03d}'
        if key not in entries or decide(row,key,approved[key],approved)!='REPLAY':
            raise ValueError('Invalid committed history '+key)
    for key,item in entries.items():
        if key not in approved or item.get('sha256')!=approved[key]:
            return 'CONFLICT'
        if int(key[1:])>n and (int(key[1:])!=n+1 or item.get('state') not in
                               ('IN_PROGRESS','FAILED','QUARANTINED')):
            raise ValueError('Invalid pending history')
    item = entries.get(batch,{})
    if 'manifest_version' in item and item['manifest_version'] != version:
        return 'CONFLICT'
    return decide(row,batch,digest,approved)
