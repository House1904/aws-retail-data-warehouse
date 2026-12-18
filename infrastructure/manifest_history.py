"""Read-only evidence check for the four manually reconciled commits."""
import argparse
import hashlib
import json
from infrastructure import dispatch_preflight as pre
from lambdas.validator import fetch
from redshift import reconcile_b002, reconcile_b003, reconcile_b004, warehouse_b004
from redshift.reconcile_b001 import require

RUN = 'e69d4798-552c-4186-bdb0-c53fff79562d'
SOURCES = {'B002': reconcile_b002, 'B003': reconcile_b003, 'B004': reconcile_b004}


def first_version(s3):
    obj = s3.get_object(Bucket='ws-retail-validated-'+pre.r.ACCOUNT,
                        Key=f'reports/B001/{RUN}.json')
    body = obj['Body']
    try:
        data = body.read(65537)
        require(len(data) == obj['ContentLength'] <= 65536, 'Invalid B001 report size')
        report = json.loads(data)
    finally:
        body.close()
    require(report['batch_id'] == 'B001' and report['run'] == RUN
            and report['state'] == 'VALIDATED' and report['errors'] == []
            and report['rows'] == 176124 and len(report['files']) == 11
            and report['sha256'] == pre.r.APPROVED['B001'], 'Check B001 report')
    return report['manifest_version']


def match(s3, batch, entry, version):
    require(isinstance(version, str) and version.strip() not in ('', 'null'),
            batch+' missing historical version')
    digest = pre.r.APPROVED[batch]
    require(entry['state'] == 'COMMITTED' and entry['sha256'] == digest,
            batch+' ledger mismatch')
    if 'manifest_version' in entry:
        require(entry['manifest_version'] == version, batch+' ledger version mismatch')
    key = batch+'/manifest.json'
    pinned, _ = fetch(s3, pre.RAW, key, 32768, version)
    current, latest = fetch(s3, pre.RAW, key, 32768)
    require(latest == version and pinned == current
            and hashlib.sha256(pinned).hexdigest() == digest, batch+' raw mismatch')
    return 'MATCHED' if 'manifest_version' in entry else 'MISSING'


def audit(session):
    pre.check(session)
    row = pre.controls(session)
    require(row and row['rev'] == 5 and row['committed'] == 4, 'Ledger changed')
    s3 = session.client('s3')
    versions = {'B001': first_version(s3)}
    for batch, source in SOURCES.items():
        versions[batch] = source.manifest_version(session)
    missing = []
    for batch, version in versions.items():
        state = match(s3, batch, row['batches'][batch], version)
        print(batch, 'VERSION_OK', version, 'LEDGER_VERSION', state)
        if state == 'MISSING':
            missing.append(batch)
    conn = warehouse_b004.base.db.connection(session.client('redshift-serverless'))
    require(warehouse_b004.committed(session.client('redshift-data'), conn),
            'Missing Redshift commits')
    pre.check(session)
    require(pre.controls(session) == row, 'Ledger changed during audit')
    print('HISTORY_AUDIT_OK 4 commits, 260148 rows')
    print('MISSING_VERSIONS', *missing)
    print('MANIFEST_HISTORY_OK READ_ONLY')
    return row, versions


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['plan', 'audit'])
    args = parser.parse_args()
    print('MANIFEST_HISTORY_PLAN_OK B001 B002 B003 B004 READ_ONLY')
    if args.action == 'audit':
        import boto3
        audit(boto3.Session(region_name=pre.r.REGION))
