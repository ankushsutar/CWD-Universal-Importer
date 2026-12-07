"""Regression cases for V5 file snapshots, tolerant reads, retries and transaction boundaries."""
import codecs
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
from openpyxl import Workbook
import cwd_importer.importer as m
from test_importer import FakeConnection


class ResilienceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.s = m.validate_config({'sources':[{'id':'laser','table':'laser','path':str(self.root),
            'columns':{'SN':'serial','Project':'model','Result':'result'},'required_headers':['SN']}]},self.root)['sources'][0]
        self.conn = FakeConnection(); self.store = m.MySQLStore(self.conn)
    def file(self, data, name='daily.csv'):
        p = self.root/name
        p.write_bytes(data if isinstance(data,bytes) else data.encode())
        return p
    def ingest(self,p): return self.store.ingest(self.s,p,m.signature(p),1)
    def test_optional_headers_null_and_reordered(self):
        p=self.file('Result,SN\nOK,001\nNG,002\n')
        self.assertEqual(self.ingest(p),(2,2)); self.assertTrue(self.store.last_checkpoint)
        self.assertIn('Project',str(self.store.last_issues))
        self.assertEqual(next(iter(self.conn.rows.values()))[-3:],('001',None,'OK'))
    def test_all_headers_missing_no_write(self):
        self.s['required_headers']=[]
        with self.assertRaisesRegex(ValueError,'No configured headers'): self.ingest(self.file('Other\nvalue\n'))
        self.assertFalse(self.conn.rows);self.assertFalse(self.conn.state)
    def test_required_and_key_header_not_optional(self):
        with self.assertRaisesRegex(ValueError,'Missing or repeated header'): self.ingest(self.file('Project,Result\nA,OK\n'))
        self.s['required_headers']=[];self.s['key_columns']=['serial']
        with self.assertRaisesRegex(ValueError,'Missing or repeated header'): self.ingest(self.file('Project,Result\nA,OK\n'))
    def test_duplicate_optional_header_never_guessed(self):
        p=self.file('SN,Project,Project,Result\n001,A,B,OK\n')
        self.assertEqual(self.ingest(p),(1,1)); self.assertIsNone(next(iter(self.conn.rows.values()))[-2])
    def test_alias_whitespace_case_and_delimiter(self):
        self.s['header_aliases']={'SN':['Serial Number']}
        p=self.file(' SERIAL  NUMBER ; Project ; RESULT \n001;A;OK\n')
        self.assertEqual(self.ingest(p),(1,1)); self.assertTrue(self.store.last_checkpoint)
    def test_malformed_middle_preserve_later_rows_and_retry(self):
        p=self.file('SN,Project,Result\n001,A,OK\n002,B\n003,C,NG\n')
        self.assertEqual(self.ingest(p),(2,2));self.assertFalse(self.store.last_checkpoint);self.assertFalse(self.conn.state)
        p.write_text('SN,Project,Result\n001,A,OK\n002,B,OK\n003,C,NG\n')
        self.assertEqual(self.ingest(p),(3,1));self.assertTrue(self.store.last_checkpoint);self.assertEqual(len(self.conn.rows),3)
    def test_active_tail_and_utf8_split(self):
        p=self.file(b'SN,Project,Result\n001,A,OK\n002,\xe2\x82')
        self.assertEqual(self.ingest(p),(1,1));self.assertFalse(self.store.last_checkpoint)
        with p.open('ab') as f:f.write(b'\xac,NG\n')
        self.assertEqual(self.ingest(p),(2,1));self.assertTrue(self.store.last_checkpoint)
    def test_unterminated_final_line_when_closed(self):
        p=self.file('SN,Project,Result\n001,A,OK')
        old=time.time()-30;os.utime(p,(old,old))
        self.assertEqual(self.ingest(p),(1,1));self.assertTrue(self.store.last_checkpoint)
    def test_explicit_newline_guard_even_if_old(self):
        self.s['require_final_newline']=True
        p=self.file('SN,Project,Result\n001,A,OK\n002,B,NG')
        old=time.time()-30;os.utime(p,(old,old))
        self.assertEqual(self.ingest(p),(1,1));self.assertFalse(self.store.last_checkpoint)
        with p.open('a') as f:f.write('\n')
        self.assertEqual(self.ingest(p),(2,1));self.assertTrue(self.store.last_checkpoint)
    def test_bom_utf16_active_tail(self):
        p=self.file(('SN,Project,Result\n001,A,OK\n002,B').encode('utf-16')+b'\x01')
        self.assertEqual(self.ingest(p),(1,1));self.assertFalse(self.store.last_checkpoint)
    def test_bom_utf32_and_legacy_encoding_fallback(self):
        p=self.file('SN,Project,Result\n001,A,OK\n'.encode('utf-32'))
        self.assertEqual(self.ingest(p),(1,1));self.assertTrue(self.store.last_checkpoint)
        self.s['encoding_fallbacks']=['cp1252']
        p=self.file('SN,Project,Result\n002,café,OK\n'.encode('cp1252'),'legacy.txt')
        self.assertEqual(self.ingest(p),(1,1));self.assertIn('café',list(self.conn.rows.values())[-1])
    def test_invalid_text_row_not_written(self):
        p=self.file(b'SN,Project,Result\n001,A,OK\n002,\xff,NG\n003,C,OK\n')
        self.assertEqual(self.ingest(p),(2,2));self.assertFalse(self.store.last_checkpoint)
    def test_repeated_header_and_trailing_delimiter(self):
        p=self.file('SN,Project,Result\n001,A,OK,\nSN,Project,Result\n002,B,NG\n')
        self.assertEqual(self.ingest(p),(2,2));self.assertTrue(self.store.last_checkpoint)
    def test_bad_quote_single_line_mode_recovers_later_row(self):
        self.s['multiline_csv']=False
        p=self.file('SN,Project,Result\n001,A,OK\n002,"broken,NG\n003,C,OK\n')
        self.assertEqual(self.ingest(p),(2,2));self.assertFalse(self.store.last_checkpoint)
    def test_multiline_field_remains_supported(self):
        p=self.file('SN,Project,Result\n001,"line one\nline two",OK\n')
        self.assertEqual(self.ingest(p),(1,1));self.assertTrue(self.store.last_checkpoint)
    def test_unclosed_quote_preserves_prefix_without_checkpoint(self):
        p=self.file('SN,Project,Result\n001,A,OK\n002,"unfinished\n')
        self.assertEqual(self.ingest(p),(1,1));self.assertFalse(self.store.last_checkpoint)
    def test_excel_missing_column_and_append_recent(self):
        p=self.root/'daily.xlsx';wb=Workbook();ws=wb.active;ws.append(['SN','Result']);ws.append(['001','OK']);wb.save(p)
        self.assertEqual(self.ingest(p),(1,1));ws.append(['002','NG']);wb.save(p);wb.close()
        self.assertEqual(self.ingest(p),(2,1));self.assertTrue(self.store.last_checkpoint)
    def test_corrupt_excel_retry_then_recover(self):
        p=self.file(b'not a zip','daily.xlsx')
        with self.assertRaises(Exception): self.ingest(p)
        self.assertFalse(self.conn.rows);self.assertFalse(self.conn.state)
        wb=Workbook();wb.active.append(['SN','Project','Result']);wb.active.append(['001','A','OK']);wb.save(p);wb.close()
        self.assertEqual(self.ingest(p),(1,1))
    def test_append_during_snapshot_reads_captured_prefix(self):
        p=self.file('SN,Project,Result\n001,A,OK\n');before=m.signature(p)
        with p.open('a') as f:f.write('002,B,NG\n')
        self.assertEqual(self.store.ingest(self.s,p,before,1),(1,1))
        self.assertEqual(self.ingest(p),(2,1))
    def test_rewritten_same_size_snapshot_rolls_back(self):
        p=self.file('SN,Project,Result\n001,A,OK\n');before=m.signature(p)
        with patch.object(m,'signature',return_value=(before[0],before[1]+1)):
            with self.assertRaisesRegex(RuntimeError,'rewritten'):self.store.ingest(self.s,p,before,1)
        self.assertFalse(self.conn.state);self.assertFalse(self.conn.rows)
    def test_sql_batch_failure_rolls_back_rows_and_state(self):
        p=self.file('SN,Project,Result\n001,A,OK\n002,B,NG\n');original=self.conn.executemany
        calls=0
        def fail_second(sql,batch):
            nonlocal calls
            calls+=1
            if calls==2:raise RuntimeError('db disconnected')
            return original(sql,batch)
        with patch.object(self.conn,'executemany',side_effect=fail_second):
            with self.assertRaisesRegex(RuntimeError,'db disconnected'):self.ingest(p)
        self.assertFalse(self.conn.rows);self.assertFalse(self.conn.state);self.assertEqual(self.ingest(p),(2,2))
    def test_checkpoint_failure_rolls_back_valid_rows(self):
        p=self.file('SN,Project,Result\n001,A,OK\n')
        with patch.object(self.conn,'execute',side_effect=RuntimeError('checkpoint failed')):
            with self.assertRaises(RuntimeError):self.ingest(p)
        self.assertFalse(self.conn.rows);self.assertFalse(self.conn.state)
    def test_stable_key_enrichment_sql_never_erases_old_values(self):
        self.s['key_columns']=['serial'];p=self.file('SN,Result\n001,OK\n')
        with patch.object(self.conn,'executemany',wraps=self.conn.executemany) as q:
            self.ingest(p);self.assertIn('`model`=COALESCE(`model`,VALUES(`model`))',q.call_args.args[0])
    def test_audit_and_retry_when_signature_unchanged(self):
        tr=m.ScanTracker();v=(1,2,b'c')
        with patch.object(m.time,'monotonic') as now:
            now.return_value=100;self.assertTrue(tr.due('f',v,True,3600));tr.done('f',v)
            now.return_value=101;self.assertFalse(tr.due('f',v,True,3600));self.assertTrue(tr.due('f',(2,3,b'c'),False,3600))
            now.return_value=3700;self.assertTrue(tr.due('f',v,True,3600));tr.done('f',v,True)
            now.return_value=3701;self.assertFalse(tr.due('f',v,True,3600));self.assertTrue(tr.due('f',(2,3,b'c'),False,3600))
            now.return_value=3760;self.assertTrue(tr.due('f',v,True,3600))
    def test_nested_unavailable_directory_isolated(self):
        bad=self.root/'bad';bad.mkdir();good=self.file('SN\n001\n');self.s['recursive']=True
        original=os.scandir;issues=[]
        def scan(path):
            if Path(path)==bad:raise PermissionError('denied')
            return original(path)
        with patch.object(m.os,'scandir',side_effect=scan):
            self.assertEqual(m.files_for(self.s,lambda path,exc:issues.append(path)),[good])
        self.assertTrue(issues)
    def test_locked_individual_file_does_not_stop_next_file(self):
        a=self.file('SN,Project,Result\n001,A,OK\n','a.csv');b=self.file('SN,Project,Result\n002,B,OK\n','b.csv')
        conn=MagicMock();conn.cursor.return_value.__enter__.return_value.fetchone.return_value=(1,)
        store=MagicMock();store.file_states.return_value={};store.last_issues=m.FileIssues();store.last_checkpoint=True
        store.ingest.side_effect=[PermissionError('locked'),(1,1)]
        with patch.object(m,'connect',return_value=(conn,'lock')),patch.object(m,'MySQLStore',return_value=store):
            m.poll({'sources':[self.s],'settle_seconds':5,'batch_size':1},{},m.ss.SourceWarnings(MagicMock()))
        self.assertEqual(store.ingest.call_count,2)
        self.assertEqual(store.ingest.call_args.args[1],b)
