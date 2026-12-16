import unittest
from redshift import dimensions as dim


class DimensionTests(unittest.TestCase):
    def test_probe_targets(self):
        sql = dim.rehearsal()
        self.assertLessEqual(len(sql), 40)
        self.assertEqual(sum(s.startswith('CREATE TEMP TABLE ws_probe_') for s in sql),10)
        self.assertIn('COUNT(DISTINCT', sql[-1])
        for stmt in sql:
            self.assertNotRegex(stmt.lower(), r'\b(dw|audit)\.|(insert into|update|delete from) stg\.')

    def test_temp_ddl_preserves_columns_without_auto(self):
        ddl, _ = dim.db.plan(dim.db.DDL.read_text())
        statements = dim.rehearsal()
        for name in dim.COUNTS:
            source = next(s for s in ddl if s.startswith('CREATE TABLE IF NOT EXISTS dw.dim_'+name+' ('))
            temp = next(s for s in statements if s.startswith('CREATE TEMP TABLE ws_probe_'+name+' ('))
            self.assertTrue(source.endswith(' DISTSTYLE AUTO'))
            self.assertEqual(temp.split('(', 1)[1], source.removesuffix(' DISTSTYLE AUTO').split('(', 1)[1])
            self.assertNotRegex(temp.upper(), r'\b(?:DISTSTYLE|SORTKEY|ENCODE)\s+AUTO\b')

    def test_calendar_aliases(self):
        for prefix in ('ws_probe_', 'dw.dim_'):
            for name,sql in zip(('date','time'), dim.calendars(prefix)):
                self.assertIn(f'LEFT JOIN {prefix}{name} AS existing_{name} ON existing_{name}.', sql)
                self.assertIn(f'WHERE existing_{name}.{name}_key IS NULL', sql)

    def test_no_reserved_old_new(self):
        sql = dim.rehearsal()
        for batch in dim.DATES:
            sql.extend(dim.dimensions(batch))
        for statement in sql:
            self.assertNotRegex(statement, r'(?i)\b(?:old|new)\b')

    def test_type_one(self):
        sql = '\n'.join(dim.dimensions('B001'))
        for name in dim.TYPE1:
            self.assertIn('UPDATE dw.dim_'+name+' SET', sql)
            self.assertIn('INSERT INTO dw.dim_'+name+' (', sql)

    def test_type_two(self):
        sql = '\n'.join(dim.dimensions('B004'))
        for name in dim.TYPE2:
            self.assertIn("UPDATE dw.dim_"+name+" SET valid_to=DATE '2025-01-01'",sql)
            self.assertIn('INSERT INTO dw.dim_'+name+' (',sql)
        self.assertEqual(sql.count('AND NOT p.is_current'),3)
        self.assertEqual(sql.count('INSERT INTO ws_dim_guard'),3)

    def test_incremental(self):
        for batch in ['B002','B003']:
            sql = '\n'.join(dim.dimensions(batch))
            self.assertIn('stg.event',sql)
            self.assertIn('stg.weather_store',sql)
            self.assertNotIn('stg.employee',sql)

    def test_quarantine_excluded(self):
        with self.assertRaises(KeyError):
            dim.dimensions('B005')

    def test_employee_lookups(self):
        sql = '\n'.join(dim.dimensions('B004'))
        self.assertIn('LEFT JOIN dw.dim_schedule',sql)
        self.assertIn('LEFT JOIN dw.dim_store',sql)
        self.assertIn('s.schedule_key IS NULL OR s.store_key IS NULL',sql)
