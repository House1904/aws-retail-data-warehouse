"""Read-only validator. Builder supplies CONTRACT and APPROVED."""
import hashlib
import json
import os


class Invalid(Exception):
    pass


def require(value, message):
    if not value:
        raise Invalid(message)


def fetch(client, bucket, key, limit, version=None):
    request = dict(Bucket=bucket, Key=key)
    if version:
        request['VersionId'] = version
    obj = client.get_object(**request)
    stream = obj['Body']
    try:
        actual = obj.get('VersionId')
        require(actual and actual != 'null' and (not version or actual == version), 'VERSION')
        require(obj['ContentLength'] <= limit, 'SIZE')
        data = stream.read(limit + 1)
        require(len(data) == obj['ContentLength'], 'TRUNCATED')
        return data, actual
    finally:
        stream.close()


def validate(event, client, bucket):
    require(isinstance(event, dict), 'INPUT')
    batch = event.get('batch_id')
    require(isinstance(batch, str) and batch in APPROVED, 'BATCH')
    key = batch + '/manifest.json'
    require(event.get('bucket') == bucket and event.get('key') == key, 'LOCATION')
    version = event.get('version_id')
    require(isinstance(version, str) and version and version != 'null', 'VERSION')
    digest = APPROVED[batch]
    require(event.get('expected_sha256') == digest, 'INPUT_HASH')
    require(event.get('sequence_no') == int(batch[1:]), 'SEQUENCE')
    blob, _ = fetch(client, bucket, key, 32768, version)
    require(hashlib.sha256(blob).hexdigest() == digest, 'MANIFEST_HASH')
    manifest = json.loads(blob)
    require(manifest['batch_id'] == batch and manifest['sequence_no'] == event['sequence_no'], 'IDENTITY')
    require(manifest['contract_version'] == CONTRACT['version'], 'CONTRACT')
    profile = manifest['profile']
    require(profile in CONTRACT['profiles'], 'PROFILE')
    files = manifest['files']
    expected = sorted(batch + '/' + table + '.csv' for table in CONTRACT['profiles'][profile])
    require(sorted(x['key'] for x in files) == expected, 'FILE_SET')
    require(sum(x['rows'] for x in files) == manifest['source_rows'], 'ROW_METADATA')
    versions = {}
    for item in files:
        name = item['key']
        data, vid = fetch(client, bucket, name, item['bytes'])
        require(len(data) == item['bytes'], 'SIZE')
        require(hashlib.sha256(data).hexdigest() == item['sha256'], 'CSV_HASH')
        versions[name] = vid
    return dict(state='VALIDATED', batch_id=batch, manifest_sha256=digest,
                manifest_version=version, file_count=len(files), source_rows=manifest['source_rows'],
                profile=profile, csv_versions=versions)


def handler(event, context):
    import boto3
    try:
        return validate(event, boto3.client('s3'), os.environ['RAW_BUCKET'])
    except Invalid as exc:
        return dict(state='REJECTED', reason=str(exc))
