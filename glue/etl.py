"""Small workshop batches. Built together with the producer contract and rules."""
import io
import sys
import tempfile


def download(root, batch, get, version=None):
    key = batch + '/manifest.json'
    blob = get(key, version)
    require(digest(blob) == APPROVED[batch], 'manifest hash mismatch')
    folder = root / 'raw' / batch
    folder.mkdir(parents=True)
    (folder / 'manifest.json').write_bytes(blob)
    for entry in json.loads(blob)['files']:
        data = get(entry['key'], None)
        require(digest(data) == entry['sha256'], 'CSV checksum mismatch: ' + entry['key'])
        (root / 'raw' / entry['key']).write_bytes(data)
    rows, sha = inspect(root, int(batch[1:]))
    require(sha == APPROVED[batch], 'contract mismatch')
    return rows


def convert(value, kind):
    if kind == 'INTEGER':
        return int(value)
    if kind == 'DATE':
        return date.fromisoformat(value)
    if kind == 'DECIMAL(12,2)':
        return Decimal(value)
    if kind.startswith('VARCHAR('):
        return value
    raise ValueError(kind)


def parquet(table, rows, batch):
    import pyarrow as pa
    import pyarrow.parquet as pq
    types = {'INTEGER': pa.int32(), 'DATE': pa.date32(), 'DECIMAL(12,2)': pa.decimal128(12, 2)}
    arrays = {}
    for col in T[table]['columns']:
        kind = col['type']
        arrays[col['target']] = pa.array(
            [convert(r[col['source']], kind) for r in rows], type=types.get(kind, pa.string()))
    arrays['batch_id'] = pa.array([batch] * len(rows), type=pa.string())
    result = pa.table(arrays)
    buffer = io.BytesIO()
    pq.write_table(result, buffer, compression='snappy')
    buffer.seek(0)
    require(pq.ParquetFile(buffer).read().equals(result), 'Parquet roundtrip failed')
    return buffer.getvalue()


def process(batch, version, run, get, put, writer=parquet):
    require(batch in APPROVED and version and version != 'null', 'invalid batch or version')
    require(re.fullmatch('[a-zA-Z0-9_-]{1,128}', run), 'invalid run id')
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        data = download(root, batch, get, version)
        master = {}
        if batch != 'B001':
            # For the fixed demo, B004 changes attributes only. Master IDs remain stable.
            initial = download(root, 'B001', get)
            for t in set(T) - set(C['profiles']['incremental']):
                master[t] = {r[header(t)[0]] for r in initial[t]}
            del initial
        errors = sorted(dq(data, int(batch[1:]), master))
    zone = 'quarantine' if errors else 'validated'
    report = dict(batch_id=batch, run=run, manifest_version=version, sha256=APPROVED[batch],
                  state='QUARANTINED' if errors else 'VALIDATED', errors=errors,
                  rows=sum(map(len, data.values())), files=[])
    if not errors:
        for table, rows in sorted(data.items()):
            key = f'tables/{table}/batch_partition={batch}/run={run}/part-00000.parquet'
            blob = writer(table, rows, batch)
            put(zone, key, blob)
            report['files'].append(dict(table=table, key=key, rows=len(rows), bytes=len(blob), sha256=digest(blob)))
    # Only the exact files in a completed report may be loaded into Redshift.
    put(zone, f'reports/{batch}/{run}.json', encoded(report))
    return report


def main():
    import boto3
    from awsglue.utils import getResolvedOptions
    args = getResolvedOptions(sys.argv, ['BATCH_ID', 'MANIFEST_VERSION', 'RUN_TOKEN'])
    s3 = boto3.client('s3', region_name='ap-southeast-1')
    account = boto3.client('sts').get_caller_identity()['Account']

    def get(key, version):
        options = {'VersionId': version} if version else {}
        obj = s3.get_object(Bucket='ws-retail-raw-'+account, Key=key, **options)
        with obj['Body'] as body:
            return body.read()

    def put(zone, key, blob):
        s3.put_object(Bucket=f'ws-retail-{zone}-{account}', Key=key, Body=blob,
                      ContentType='application/json' if key.endswith('.json') else 'application/octet-stream')

    report = process(args['BATCH_ID'], args['MANIFEST_VERSION'], args['RUN_TOKEN'], get, put)
    print(report['batch_id'], report['state'], report['rows'], len(report['errors']))


if __name__ == '__main__':
    main()
