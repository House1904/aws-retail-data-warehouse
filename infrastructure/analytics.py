"""Phase 13. Pinned Glue partitions and an explicit Athena validation query."""
import argparse
import json
import time
from pathlib import Path
from infrastructure import catalog_sources as src
from redshift.reconcile_b001 import ACCOUNT, REGION, require

ROOT = Path(__file__).resolve().parents[1]
PATH = Path(__file__).with_suffix('.json')
DB = 'ws_retail_validated'
WG = 'ws-retail-analytics'
RESULTS = 'ws-retail-query-results-' + ACCOUNT
OUTPUT = f's3://{RESULTS}/athena/retail/'
LIMIT = 100 * 1024 * 1024
RUNS = {
    'B001': 'e69d4798-552c-4186-bdb0-c53fff79562d',
    'B002': 'ac5dc0ac-0412-4395-b7e2-af3685e69aba',
    'B003': '7fc11bfb-4acf-4f50-aad1-91ebe3276cd4',
    'B004': 'b2b0e8b2-c0c6-45be-a8e1-f5869daa4e40',
}
TABLES = json.loads((ROOT/'producer/contract.json').read_text(encoding='utf8'))['tables']
TYPES = {'INTEGER':'int','VARCHAR(256)':'string','VARCHAR(5)':'string',
         'DATE':'date','DECIMAL(12,2)':'decimal(12,2)'}
KEYS = [dict(Name='batch_partition', Type='string')]


def location(table, batch=None):
    base = f's3://{src.BUCKET}/tables/{table}/'
    return base if batch is None else base+f'batch_partition={batch}/run={RUNS[batch]}/'


def descriptor(table, batch=None):
    cols = [dict(Name=c['target'], Type=TYPES[c['type']]) for c in TABLES[table]['columns']]
    cols.append(dict(Name='batch_id', Type='string'))
    prefix = 'org.apache.hadoop.hive.ql.io.parquet.'
    return dict(Columns=cols, Location=location(table,batch),
                InputFormat=prefix+'MapredParquetInputFormat',
                OutputFormat=prefix+'MapredParquetOutputFormat',
                SerdeInfo=dict(SerializationLibrary=prefix+'serde.ParquetHiveSerDe'))


def workgroup():
    result = dict(OutputLocation=OUTPUT, ExpectedBucketOwner=ACCOUNT,
                  EncryptionConfiguration=dict(EncryptionOption='SSE_S3'))
    return dict(EnforceWorkGroupConfiguration=True, BytesScannedCutoffPerQuery=LIMIT,
                PublishCloudWatchMetricsEnabled=True, ResultConfiguration=result)


def template():
    resources = {}
    def add(name, kind, **props):
        resources[name] = dict(Type='AWS::'+kind, Properties=props)
    add('RetailDatabase','Glue::Database', CatalogId={'Ref':'AWS::AccountId'},
        DatabaseInput=dict(Name=DB))
    add('Analytics','Athena::WorkGroup',Name=WG,State='ENABLED',WorkGroupConfiguration=workgroup())
    common = dict(CatalogId={'Ref':'AWS::AccountId'},DatabaseName={'Ref':'RetailDatabase'})
    for table in sorted(TABLES):
        name = 'Table'+table.title().replace('_','')
        spec = dict(Name=table,TableType='EXTERNAL_TABLE',PartitionKeys=KEYS,
                    Parameters={'classification':'parquet','EXTERNAL':'TRUE'},
                    StorageDescriptor=descriptor(table))
        add(name,'Glue::Table',TableInput=spec, **common)
        for batch, counts in src.COUNTS.items():
            if table in counts:
                part = dict(Values=[batch],StorageDescriptor=descriptor(table,batch))
                add(name+batch,'Glue::Partition',TableName={'Ref':name},PartitionInput=part,**common)
    return dict(AWSTemplateFormatVersion='2010-09-09',Resources=resources)


def plan():
    src.plan()
    require(set(TABLES)==set(src.COUNTS['B001']) and set(RUNS)==set(src.COUNTS),'Check scope')
    doc = template()
    require(len(doc['Resources'])==37 and len(PATH.read_bytes())<=51200 and
            json.loads(PATH.read_text(encoding='utf8'))==doc, 'Review analytics.json')
    print('ANALYTICS_PLAN_OK 37 resources 11 tables 24 partitions NO_SQL')


def check_descriptor(actual, expected):
    for key in ['Location','InputFormat','OutputFormat']:
        require(actual[key]==expected[key], 'Unexpected '+key)
    require(actual['SerdeInfo']['SerializationLibrary']==expected['SerdeInfo']['SerializationLibrary'],
            'Unexpected Parquet SerDe')
    require([(c['Name'],c['Type']) for c in actual['Columns']]==
            [(c['Name'],c['Type']) for c in expected['Columns']], 'Unexpected column layout')


def verify(glue, athena):
    group = athena.get_work_group(WorkGroup=WG)['WorkGroup']
    cfg = group['Configuration']
    require(group['State']=='ENABLED','Check Athena state')
    for key, value in workgroup().items():
        if key=='ResultConfiguration':
            for k,v in value.items():
                require(cfg[key].get(k)==v, 'Unexpected result setting '+k)
        else:
            require(cfg.get(key)==value, 'Unexpected workgroup setting '+key)
    args = dict(CatalogId=ACCOUNT,DatabaseName=DB)
    names = {t['Name'] for page in glue.get_paginator('get_tables').paginate(**args)
             for t in page['TableList']}
    require(names==set(TABLES), 'Unexpected catalog tables')
    for table in sorted(TABLES):
        ref = dict(args,TableName=table)
        item = glue.get_table(**args,Name=table)['Table']
        require(item['TableType']=='EXTERNAL_TABLE' and
                [(x['Name'], x['Type']) for x in item['PartitionKeys']]==[('batch_partition','string')]
                and item.get('Parameters',{}).get('projection.enabled','false').lower()=='false',
                'Review table '+table)
        check_descriptor(item['StorageDescriptor'],descriptor(table))
        parts = [p for page in glue.get_paginator('get_partitions').paginate(**ref)
                 for p in page['Partitions']]
        expected = sorted([b] for b,c in src.COUNTS.items() if table in c)
        require(sorted(p['Values'] for p in parts)==expected,'Check partitions '+table)
        for p in parts:
            check_descriptor(p['StorageDescriptor'],descriptor(table,p['Values'][0]))
    print('ANALYTICS_VERIFY_OK 11 tables 24 partitions NO_QUERY_STARTED')


def sql():
    queries = []
    for table in sorted(TABLES):
        units = 'sum(quantity)' if table=='sales_detail' else 'CAST(0 AS bigint)'
        queries.append(f"""SELECT '{table}' AS source_table, batch_partition, batch_id,
       "$path" AS source_file, count(*) AS row_total, {units} AS units
FROM "{DB}"."{table}"
GROUP BY batch_partition, batch_id, "$path" """)
    return '\nUNION ALL\n'.join(q.rstrip() for q in queries)


def reconcile(rows):
    expected = {(t,b):n for b,c in src.COUNTS.items() for t,n in c.items()}
    quantities = {b['batch']:b.get('quantity',0) for b in src.pre.r.REFS}
    bills = units = total = 0
    for table, batch, embedded, path, count, qty in rows:
        require((table,batch) in expected and embedded==batch and
                path==location(table,batch)+'part-00000.parquet','Unexpected source '+str(path))
        require(int(count)==expected.pop((table,batch)), 'Row mismatch '+table+' '+batch)
        require(int(qty)==(quantities[batch] if table=='sales_detail' else 0), 'Quantity mismatch')
        total += int(count)
        units += int(qty)
        if table=='sales':
            bills += int(count)
    require(not expected and (total,bills,units)==(260148,21646,129270),'Incomplete result')
    print('ATHENA_COUNTS_OK 260148 rows 21646 bills 129270 units B005_EXCLUDED')


def results(client, qid):
    args = dict(QueryExecutionId=qid)
    for _ in range(60):
        q = client.get_query_execution(**args)['QueryExecution']
        require(q['WorkGroup']==WG and q['Query'].strip()==sql().strip(),
                'Wrong query or workgroup')
        status = q['Status']
        if status['State']=='SUCCEEDED':
            break
        require(status['State'] in ('QUEUED','RUNNING'),str(status))
        time.sleep(2)
    else:
        raise RuntimeError('Still pending. Use results --id '+qid)
    rows = [[v.get('VarCharValue') for v in row['Data']]
            for page in client.get_paginator('get_query_results').paginate(**args)
            for row in page['ResultSet']['Rows']]
    require(rows and rows[0]==['source_table','batch_partition','batch_id','source_file','row_total','units'],
            'Review result columns')
    reconcile(rows[1:])
    print('SCANNED_BYTES',q['Statistics']['DataScannedInBytes'])


def run(session, action, qid=None):
    require(action in ('preview','verify','query','results'), 'Unknown action')
    require(src.audit(session)==RUNS,'Run IDs differ from phase 12F')
    s3 = session.client('s3')
    require(s3.get_bucket_location(Bucket=RESULTS,ExpectedBucketOwner=ACCOUNT)['LocationConstraint']==REGION,
            'Check query results bucket')
    glue, athena = session.client('glue'),session.client('athena')
    if action=='preview':
        for api, method, field, name in [(glue,'get_databases','DatabaseList',DB),
                                         (athena,'list_work_groups','WorkGroups',WG)]:
            options = {}
            while True:
                page = getattr(api,method)(**options)
                require(all(x['Name']!=name for x in page[field]),'Already exists '+name)
                if not page.get('NextToken'):
                    break
                options = {'NextToken':page['NextToken']}
        print('ANALYTICS_PREVIEW_OK CREATE NO_SQL')
        return
    verify(glue, athena)
    if action=='query':
        qid = athena.start_query_execution(QueryString=sql(),WorkGroup=WG,
              QueryExecutionContext=dict(Catalog='AwsDataCatalog',Database=DB))['QueryExecutionId']
        print('ATHENA_QUERY_ID',qid,flush=True)
    if action in ('query','results'):
        results(athena,qid)
        src.pre.check(session)


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action',choices=['plan','preview','verify','query','results'])
    parser.add_argument('--id')
    args = parser.parse_args()
    if bool(args.id)!=(args.action=='results'):
        parser.error('Use --id only with results, which requires it')
    plan()
    if args.action!='plan':
        import boto3
        run(boto3.Session(region_name=REGION),args.action,args.id)
