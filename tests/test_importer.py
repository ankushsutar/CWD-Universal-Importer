import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from openpyxl import Workbook
import cwd_importer.importer as m
class FakeConnection:
    """Transactional test double; not a MySQL SQL/parser test."""
    def __init__(self):
        self.rows = {}; self.state = {}; self.pending = {}; self.pending_state = {}
        self.commits = 0; self.rollbacks = 0
    def cursor(self): return self
    def __enter__(self): return self
    def __exit__(self, *args): pass
    def executemany(self, sql, batch):
        count = 0
        for row in batch:
            if row[0] not in self.rows and row[0] not in self.pending:
                self.pending[row[0]] = row; count += 1
        return count
    def execute(self, sql, values):
        self.pending_state[values[:2]] = values[3:]
    def commit(self):
        self.rows.update(self.pending); self.state.update(self.pending_state)
        self.pending.clear(); self.pending_state.clear(); self.commits += 1
    def rollback(self):
        self.pending.clear(); self.pending_state.clear(); self.rollbacks += 1


class ImportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.root = Path(self.tmp.name)
        self.s = dict(id='M1', table='machine_records', path=str(self.root),
                      patterns=['*.csv','*.txt','*.xlsx'], recursive=False, sheet=0, header_row=1,
                      encoding='utf-8-sig', delimiter='auto', trim_strings=True,
                      require_final_newline=False, columns={'Event ID':'event_id','SN':'serial','OK/NG':'result'},
                      key_columns=['event_id'], dedup_mode='content')
        self.conn = FakeConnection(); self.store = m.MySQLStore(self.conn)
    def tearDown(self): self.tmp.cleanup()
    def csv(self, name, body):
        f=self.root/name; f.write_text(body, encoding='utf-8'); return f
    def ingest(self, f): return self.store.ingest(self.s, f, m.signature(f), 1)
    def test_new_files_and_cross_file_duplicates(self):
        a=self.csv('day1.csv','Event ID,SN,OK/NG\nA,001,OK\nB,002,NG\n')
        b=self.csv('day2.txt','Event ID|SN|OK/NG\nB|002|NG\nC|003|OK\n')
        self.assertEqual(self.ingest(a),(2,2)); self.assertEqual(self.ingest(b),(2,1))
        self.assertEqual(self.ingest(a),(2,0)); self.assertEqual(len(self.conn.rows),3)
    def test_same_csv_append(self):
        a=self.csv('day1.csv','Event ID,SN,OK/NG\nA,001,OK\n')
        self.assertEqual(self.ingest(a),(1,1))
        with a.open('a') as f: f.write('B,002,NG\n')
        self.assertEqual(self.ingest(a),(2,1)); self.assertEqual(len(self.conn.rows),2)
    def test_same_excel_append(self):
        a=self.root/'daily.xlsx'; w=Workbook(); ws=w.active
        ws.append(['Event ID','SN','OK/NG']); ws.append(['A','001','OK']); w.save(a)
        self.assertEqual(self.ingest(a),(1,1))
        ws.append(['B','002','NG']); w.save(a); w.close()
        self.assertEqual(self.ingest(a),(2,1)); self.assertEqual(len(self.conn.rows),2)
        self.assertIn('001', next(iter(self.conn.rows.values())))
    def test_malformed_row_rolls_back_all_batches_and_checkpoint(self):
        a=self.csv('day.csv','Event ID,SN,OK/NG\nA,001,OK\nB,002\n')
        with self.assertRaises(ValueError): self.ingest(a)
        self.assertEqual(self.conn.rows,{}); self.assertEqual(self.conn.state,{})
        self.assertEqual(self.conn.rollbacks,1)
    def test_changed_during_read_rolls_back(self):
        a=self.csv('day.csv','Event ID,SN,OK/NG\nA,001,OK\n')
        before=m.signature(a)
        with patch.object(m,'signature',return_value=(before[0]+1,before[1])):
            with self.assertRaises(RuntimeError): self.store.ingest(self.s,a,before,1)
        self.assertEqual(self.conn.rows,{}); self.assertEqual(self.conn.state,{})
    def test_blank_key_and_wrong_header(self):
        a=self.csv('day.csv','Event ID,SN,OK/NG\n,001,OK\n')
        with self.assertRaisesRegex(ValueError,'blank unique key'): self.ingest(a)
        a=self.csv('day.csv','Event ID,SN,Result\nA,001,OK\n')
        with self.assertRaisesRegex(ValueError,'Missing or repeated header'): self.ingest(a)
    def test_content_and_file_row_modes(self):
        a=self.csv('day.csv','Event ID,SN,OK/NG\nA,001,OK\nA,001,OK\n')
        self.s['key_columns']=[]
        self.assertEqual(self.ingest(a),(2,1))
        self.conn=FakeConnection(); self.store=m.MySQLStore(self.conn)
        self.s['dedup_mode']='file_row'
        self.assertEqual(self.ingest(a),(2,2)); self.assertEqual(self.ingest(a),(2,0))
    def test_header_row_and_normalization(self):
        a=self.csv('day.txt','Machine log\n EVENT ID ; SN ; OK/NG \nA;0001;OK\n')
        self.s['header_row']=2
        rec=list(m.records(a,self.s))[0]
        self.assertEqual(rec[3],3); self.assertEqual(rec[4]['serial'],'0001')
    def test_identity_contract(self):
        old=m.identity_contract(self.s)
        self.s['columns']['Extra']='extra'
        self.assertEqual(old,m.identity_contract(self.s))
        self.s['key_columns']=[]
        self.assertNotEqual(old,m.identity_contract(self.s))
    def test_temp_files_ignored_and_checkpoint_signature_changes(self):
        a=self.csv('A.CSV','Event ID,SN,OK/NG\nA,001,OK\n')
        self.csv('~$temp.xlsx','ignore')
        self.assertEqual(m.files_for(self.s),[a])
        before=m.signature(a); self.ingest(a)
        saved=next(iter(self.conn.state.values()))
        self.assertEqual(saved,(*before,m.config_signature(self.s)))
        with a.open('a') as f: f.write('B,002,NG\n')
        self.assertNotEqual(before,m.signature(a))
    def test_final_newline_guard(self):
        a=self.csv('day.csv','Event ID,SN,OK/NG\nA,001,OK')
        self.s['require_final_newline']=True
        with self.assertRaisesRegex(ValueError,'final newline'): self.ingest(a)

if __name__=='__main__': unittest.main()
