import datetime as dt
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
from openpyxl import Workbook
import cwd_importer.importer as m
import cwd_importer.date_filter as df
import cwd_importer.sql_source as ss
from test_importer import FakeConnection
from test_sql_source import raw


def policy(**kw):
    return {'enabled': True, 'field': 'event_time', 'from_date': '28-11-2026', **kw}


class DateFilterTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.raw = {'id':'date-machine','table':'date_machine','path':str(self.root), 'columns':{'SN':'serial','Time':'event_time','Result':'result'},'date_filter':policy()}
        self.s = self.config()
        self.conn = FakeConnection(); self.store = m.MySQLStore(self.conn)
    def config(self):
        return m.validate_config({'sources':[self.raw]}, self.root)['sources'][0]
    def file(self, text, name='production.csv'):
        f = self.root/name; f.write_text(text, encoding='utf-8'); return f
    def ingest(self, f):
        return self.store.ingest(self.s, f, m.signature(f), 1)
    def test_day_first_iso_and_midnight_boundary(self):
        f=self.file('SN,Time,Result\n1,27-11-2026 23:59:59,OK\n2,28-11-2026 00:00:00,OK\n3,2026-11-29 09:00:00,OK\n')
        self.assertEqual(self.ingest(f),(2,2));self.assertEqual(self.store.last_issues.excluded,1)
        self.assertEqual({r[-3] for r in self.conn.rows.values()},{'2','3'})
    def test_optional_end_inclusive(self):
        self.raw['date_filter']['to_date']='28-11-2026';self.s=self.config()
        f=self.file('SN,Time\n1,27/11/2026\n2,28/11/2026 23:59:59\n3,29/11/2026\n')
        self.assertEqual(self.ingest(f),(1,1));self.assertEqual(self.store.last_issues.excluded,2)
    def test_append_new_and_old_rows(self):
        f=self.file('SN,Time\n1,28-11-2026\n');self.assertEqual(self.ingest(f),(1,1))
        with f.open('a') as out:out.write('2,27-11-2026\n3,29-11-2026\n')
        self.assertEqual(self.ingest(f),(2,1));self.assertEqual(len(self.conn.rows),2)
    def test_excel_native_date_with_custom_format(self):
        self.raw['date_filter']['format']='%d/%m/%Y';self.s=self.config()
        f=self.root/'daily.xlsx';w=Workbook();w.active.append(['SN','Time']);w.active.append(['1',dt.datetime(2026,11,27,23,59)]);w.active.append(['2',dt.datetime(2026,11,28)]);w.save(f)
        self.assertEqual(self.ingest(f),(1,1));w.active.append(['3',dt.datetime(2026,11,29)]);w.save(f);w.close()
        self.assertEqual(self.ingest(f),(2,1))
    def test_timezone_conversion(self):
        p=self.s['date_filter'];self.assertFalse(df.accepts(p,{'event_time':'2026-11-27T18:29:59Z'}));self.assertTrue(df.accepts(p,{'event_time':'2026-11-27T18:30:00Z'}))
    def test_invalid_or_blank_date_pending_valid_siblings_commit(self):
        f=self.file('SN,Time\n1,28-11-2026\n2,\n3,31-11-2026\n4,29-11-2026\n5,10:30:00\n')
        self.assertEqual(self.ingest(f),(2,2));self.assertFalse(self.store.last_checkpoint);self.assertEqual(self.store.last_issues.count,4) # optional Result + 3 dates
        self.assertFalse(self.conn.state)
        f.write_text('SN,Time\n1,28-11-2026\n2,28-11-2026\n3,29-11-2026\n4,29-11-2026\n5,29-11-2026\n')
        self.assertEqual(self.ingest(f),(5,3));self.assertTrue(self.store.last_checkpoint)
    def test_missing_date_header_never_bypasses(self):
        with self.assertRaisesRegex(ValueError,'Missing or repeated header'):self.ingest(self.file('SN,Result\n1,OK\n'))
        self.assertFalse(self.conn.rows);self.assertFalse(self.conn.state)
    def test_filter_change_replay_identity_preserved(self):
        f=self.file('SN,Time\n1,27-11-2026\n2,28-11-2026\n');self.ingest(f);old=self.s
        self.raw['date_filter']['from_date']='27-11-2026';self.s=self.config()
        self.assertNotEqual(m.config_signature(old),m.config_signature(self.s));self.assertEqual(m.identity_contract(old),m.identity_contract(self.s));self.assertEqual(self.ingest(f),(2,1))
        self.raw['date_filter']['from_date']='29-11-2026';self.s=self.config();self.assertEqual(self.ingest(f),(0,0));self.assertEqual(len(self.conn.rows),2)
    def test_disabled_and_old_config(self):
        f=self.file('SN,Time\n1,27-11-2026\n2,\n');self.raw['date_filter']={'enabled':False};self.s=self.config();self.assertEqual(self.ingest(f),(2,2))
        del self.raw['date_filter'];self.s=self.config();self.assertEqual(self.ingest(f),(2,0))
    def test_filename_filter_time_only_data(self):
        self.raw['date_filter']=policy(source='filename',filename_regex=r'(?P<date>\d{4}_\d{2}_\d{2})',format='%Y_%m_%d');self.s=self.config()
        self.assertEqual(self.ingest(self.file('SN,Time\n1,12:01:00\n','2026_11_27.csv')),(0,0))
        self.assertEqual(self.ingest(self.file('SN,Time\n2,12:01:00\n','2026_11_28.csv')),(1,1))
        with self.assertRaisesRegex(ValueError,'No event date'):self.ingest(self.file('SN,Time\n3,12:01:00\n','unknown.csv'))
    def test_format_and_validation(self):
        for p in [policy(from_date='31-11-2026'),policy(to_date='27-11-2026'),policy(field='missing'),policy(timezone='Mars/No'),policy(format='%H:%M'),policy(source='filename',filename_regex='(.*)')]:
            self.raw['date_filter']=p
            with self.subTest(p=p),self.assertRaises(ValueError):self.config()
        self.assertTrue(df.accepts(self.s['date_filter'],{'event_time':'28.11.2026 10:31:02 PM'}))
        self.assertTrue(df.accepts(self.s['date_filter'],{'event_time':'01-12-2026'}))
    def test_date_filter_change_live_json(self):
        path=self.root/'machine.json';path.write_text(json.dumps(self.raw));a,e=m.machine_configs(self.root);self.assertFalse(e)
        self.raw['date_filter']['from_date']='2026-11-29';path.write_text(json.dumps(self.raw));b,e=m.machine_configs(self.root);self.assertFalse(e);self.assertNotEqual(m.config_signature(a[path.name]),m.config_signature(b[path.name]))
    def test_rollback_in_filtered_file(self):
        f=self.file('SN,Time\n1,28-11-2026\n2,29-11-2026\n');real=self.conn.executemany
        def fail(sql,batch):
            if batch[0][-3]=='2':raise RuntimeError('connection interrupted')
            return real(sql,batch)
        with patch.object(self.conn,'executemany',side_effect=fail),self.assertRaises(RuntimeError):self.ingest(f)
        self.assertFalse(self.conn.rows);self.assertFalse(self.conn.state);self.assertEqual(self.ingest(f),(2,2))


class SQLDateTests(unittest.TestCase):
    def config(self, mode='incremental'):
        r=raw(mode);r['tables'][0]['columns']['Time']='event_time';r['date_filter']=policy();r['tables'][1]['date_filter']={'enabled':False}
        return ss.config(r,r['tables'][0],m.ident,m.SOURCE_ID),ss.config(r,r['tables'][1],m.ident,m.SOURCE_ID)
    def test_inheritance_override_and_all_excluded_page_advances(self):
        s,master=self.config();self.assertIsNone(master['date_filter']);db=MagicMock();c=db.cursor.return_value.__enter__.return_value
        self.assertEqual(ss.ingest(db,s,[(1,'A','OK',dt.date(2026,11,27))],None,m.ident,m.row_hash,m.normalize),(0,0))
        c.executemany.assert_not_called();self.assertEqual(c.execute.call_args.args[1],(s['id'],1,df.fingerprint(s['date_filter'])))
    def test_mixed_dates_and_rollback_invalid(self):
        s,_=self.config();db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.executemany.return_value=1
        self.assertEqual(ss.ingest(db,s,[(1,'a','OK','27-11-2026'),(2,'b','OK','28-11-2026')],None,m.ident,m.row_hash,m.normalize),(1,1));self.assertEqual(c.execute.call_args.args[1][1],2)
        db.reset_mock();
        with self.assertRaisesRegex(ValueError,'source ID 4'):ss.ingest(db,s,[(3,'c','OK','28-11-2026'),(4,'d','OK',None)],2,m.ident,m.row_hash,m.normalize)
        db.rollback.assert_called_once();db.commit.assert_not_called()
    def test_checkpoint_policy_changes_and_upgrade(self):
        s,master=self.config();db=MagicMock();c=db.cursor.return_value.__enter__.return_value
        c.fetchone.return_value=(42,None);self.assertIsNone(ss.checkpoint(db,s));self.assertEqual(ss.checkpoint(db,master),42)
        c.fetchone.return_value=(42,df.fingerprint(s['date_filter']));self.assertEqual(ss.checkpoint(db,s),42);self.assertIsNone(ss.checkpoint(db,master))
        s['date_filter']['from_date']='2026-11-27';self.assertIsNone(ss.checkpoint(db,s))
    def test_sql_checkpoint_migration(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchone.return_value=None;ss.init(db)
        self.assertTrue(any('ADD COLUMN date_filter_hash' in call.args[0] for call in c.execute.call_args_list))
    def test_sql_empty_full_scan_resets_with_policy(self):
        s,_=self.config('full_scan');db=MagicMock();c=db.cursor.return_value.__enter__.return_value
        ss.ingest(db,s,[],7,m.ident,m.row_hash,m.normalize);self.assertEqual(c.execute.call_args.args[1],(s['id'],None,df.fingerprint(s['date_filter'])))
