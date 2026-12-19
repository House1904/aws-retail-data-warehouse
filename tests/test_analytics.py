import json
import sqlite3
import unittest
from collections import Counter
from unittest.mock import Mock,patch
from infrastructure import analytics as a


def sample():
    qty = {'B001':86786,'B002':20972,'B003':21512}
    return [[t,b,b,a.location(t,b)+'part-00000.parquet',str(n),
             str(qty[b] if t=='sales_detail' else 0)]
            for b,c in a.src.COUNTS.items() for t,n in c.items()]


class AnalyticsTests(unittest.TestCase):
    def test_template(self):
        a.plan()
        resources=a.template()['Resources']
        self.assertEqual(Counter(x['Type'] for x in resources.values()),
            {'AWS::Glue::Database':1,'AWS::Glue::Table':11,'AWS::Glue::Partition':24,
             'AWS::Athena::WorkGroup':1})
        self.assertNotIn('B005',json.dumps(resources))
        self.assertTrue(a.workgroup()['EnforceWorkGroupConfiguration'])
        self.assertEqual(a.workgroup()['ResultConfiguration']['ExpectedBucketOwner'],a.ACCOUNT)
        self.assertEqual(a.workgroup()['BytesScannedCutoffPerQuery'],104857600)

    def test_schema(self):
        col=lambda t:{c['Name']:c['Type'] for c in a.descriptor(t)['Columns']}
        self.assertEqual(col('product')['price'],'decimal(12,2)')
        self.assertEqual(col('sales_detail')['quantity'],'int')
        self.assertEqual(col('customer_visit')['visit_date'],'date')
        self.assertEqual(col('customer')['batch_id'],'string')

    def test_catalog(self):
        glue,athena=Mock(),Mock()
        athena.get_work_group.return_value={'WorkGroup':dict(State='ENABLED',Configuration=a.workgroup())}
        glue.get_table.side_effect=lambda Name,**kw:dict(Table=dict(TableType='EXTERNAL_TABLE',
            PartitionKeys=a.KEYS,StorageDescriptor=a.descriptor(Name)))
        def paginator(method):
            pg=Mock()
            if method=='get_tables':
                pg.paginate.return_value=[dict(TableList=[dict(Name=t) for t in a.TABLES])]
            else:
                pg.paginate.side_effect=lambda TableName,**kw:[dict(Partitions=[
                    dict(Values=[b],StorageDescriptor=a.descriptor(TableName,b))
                    for b,c in a.src.COUNTS.items() if TableName in c])]
            return pg
        glue.get_paginator.side_effect=paginator
        a.verify(glue,athena)
        athena.start_query_execution.assert_not_called()
        athena.get_work_group.return_value['WorkGroup']['Configuration']['EnforceWorkGroupConfiguration']=False
        with self.assertRaises(RuntimeError):
            a.verify(glue,athena)

    def test_invalid_rows(self):
        for i,v in [(0,'unknown'),(1,'B005'),(2,'B003'),(3,'s3://wrong/'),(4,'0'),(5,'7')]:
            rows=sample()
            rows[0][i]=v
            with self.assertRaises(RuntimeError):
                a.reconcile(rows)
        for rows in (sample()[:-1],sample()+sample()[:1]):
            with self.assertRaises(RuntimeError):
                a.reconcile(rows)

    def test_sql_grouping_simulation(self):
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute("ATTACH DATABASE ':memory:' AS "+a.DB)
        for t in a.TABLES:
            db.execute(f'CREATE TABLE {a.DB}."{t}" (batch_partition text,batch_id text,"$path" text,quantity int)')
        for t,b,embedded,path,n,qty in sample():
            n=int(n)
            db.executemany(f'INSERT INTO {a.DB}."{t}" VALUES (?,?,?,?)',
                ((b,embedded,path,int(qty)//n+int(i<int(qty)%n)) for i in range(n)))
        a.reconcile(db.execute(a.sql()).fetchall())

    @patch.object(a.src,'audit',return_value={})
    def test_wrong_runs(self,audit):
        session=Mock()
        with self.assertRaises(RuntimeError):
            a.run(session,'query')
        session.client.assert_not_called()

    def test_failed_query(self):
        client=Mock()
        client.get_query_execution.return_value=dict(QueryExecution=dict(WorkGroup=a.WG,
            Query=a.sql(),Status=dict(State='FAILED')))
        with self.assertRaises(RuntimeError):
            a.results(client,'old')
        client.start_query_execution.assert_not_called()
