import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import cwd_importer.importer as m
from cwd_importer import runtime
from cwd_importer import healthcheck
class DeploymentTests(unittest.TestCase):
    def test_container_path_and_windows_identity(self):
        raw = {'id':'laser','table':'laser','path':r'C:\Data MES','container_path':'/data/laser','columns':{'SN':'serial'}}
        with patch.dict(os.environ, {'CWD_CONTAINER':'1','CWD_PATH_CASE':'windows'}):
            source = m.validate_config({'sources':[raw]}, Path('.'))['sources'][0]
            self.assertEqual(source['path'], '/data/laser')
            self.assertEqual(m.path_token('Daily.CSV'), 'daily.csv')
        self.assertEqual(raw['path'], r'C:\Data MES')

    @unittest.skipIf(os.name == 'nt', 'Linux path validation')
    def test_unmapped_unc_rejected(self):
        with patch.dict(os.environ, {'CWD_CONTAINER':'1'}):
            with self.assertRaisesRegex(ValueError, 'container_path'):
                m.validate_config({'sources':[{'id':'m','table':'m','path':r'\\10.0.1.249\test file','columns':{'SN':'serial'}}]}, Path('.'))

    def test_credentials_reload_and_removal(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {}, clear=True):
            root = Path(tmp); env = root/'.env'
            env.write_text("PW='old'\nMYSQL_HOST=127.0.0.1\n")
            self.assertEqual(runtime.settings(root)['PW'], 'old')
            env.write_text("PW='new'\n")
            self.assertEqual(runtime.settings(root)['PW'], 'new')
            env.write_text('')
            self.assertNotIn('PW', runtime.settings(root))
            self.assertNotIn('PW', os.environ)

    def test_destination_host_mapping(self):
        with patch.dict(os.environ, {'CWD_CONTAINER':'1'}):
            self.assertEqual(runtime.destination_host({'MYSQL_HOST':'127.0.0.1'}), 'host.docker.internal')
            self.assertEqual(runtime.destination_host({'MYSQL_HOST':'10.0.0.10'}), '10.0.0.10')
            self.assertEqual(runtime.destination_host({'MYSQL_HOST':'127.0.0.1','CWD_DOCKER_MYSQL_HOST':'mysql'}), 'mysql')
        with patch.dict(os.environ, {'CWD_CONTAINER':'0'}):
            self.assertEqual(runtime.destination_host({'MYSQL_HOST':'127.0.0.1'}), '127.0.0.1')

    def test_health_missing_invalid_stale_unhealthy_and_recovery(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {'CWD_HEALTH_FILE':str(Path(tmp)/'health.json'),'CWD_HEALTH_MAX_AGE':'300'}):
            path = Path(os.environ['CWD_HEALTH_FILE'])
            self.assertFalse(healthcheck.healthy()); path.write_text('{'); self.assertFalse(healthcheck.healthy())
            m.heartbeat(False); self.assertFalse(healthcheck.healthy())
            m.heartbeat(True); self.assertTrue(healthcheck.healthy())
            path.write_text(json.dumps({'ok':True,'time':time.time()-301})); self.assertFalse(healthcheck.healthy())
            m.heartbeat(True); self.assertTrue(healthcheck.healthy())

    def test_permission_failure_propagates(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(m.os,'scandir',side_effect=PermissionError('share denied')):
            with self.assertRaises(PermissionError): m.files_for({'path':tmp,'patterns':['*.csv'],'recursive':False})

    def test_missing_path_propagates(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(FileNotFoundError): m.files_for({'path':str(Path(tmp)/'offline'),'patterns':['*.csv'],'recursive':False})

    def test_recursive_nested_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); sub=root/'sub'; sub.mkdir(); f=sub/'DATA.CSV'; f.write_text('SN\n1\n')
            self.assertEqual(m.files_for({'path':tmp,'patterns':['*.csv'],'recursive':True}), [f])
            self.assertEqual(m.files_for({'path':tmp,'patterns':['*.csv'],'recursive':False}), [])

    def test_graceful_sigterm(self):
        if os.name == 'nt': self.skipTest('POSIX signal test')
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)/'Machine_config'; folder.mkdir(); health=Path(tmp)/'health.json'
            env={**os.environ,'CWD_HEALTH_FILE':str(health)}
            proc=subprocess.Popen([sys.executable,str(m.ROOT/'importer.py'),'--machine-config',str(folder),'--poll-seconds','60'],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,env=env,text=True)
            try:
                for _ in range(100):
                    if health.exists(): break
                    time.sleep(.03)
                self.assertTrue(health.exists())
                proc.terminate(); out,_=proc.communicate(timeout=5)
                self.assertEqual(proc.returncode,0); self.assertIn('Stopped.',out)
                self.assertFalse(json.loads(health.read_text())['ok'])
            finally:
                if proc.poll() is None: proc.kill(); proc.communicate()

    def test_pending_registration_retries_ddl(self):
        s={'id':'laser','table':'laser','columns':{'SN':'serial'},'key_columns':[],'dedup_mode':'content','trim_strings':True}
        db=MagicMock(); c=db.cursor.return_value.__enter__.return_value
        c.fetchone.side_effect=[('laser',m.identity_contract(s),1),('laser',),None]
        c.fetchall.return_value=[('_cwd_hash','binary(32)','NO','PRI'),*[(k,'text','NO','') for k in ('_cwd_file','_cwd_sheet','_cwd_row','_cwd_imported_utc','serial')]]
        m.MySQLStore(db).prepare(s)
        queries=[call.args[0] for call in c.execute.call_args_list]
        self.assertTrue(any(q.startswith('CREATE TABLE `laser`') for q in queries)); self.assertTrue(any('SET provisioning=0' in q for q in queries))

    def test_completed_registry_missing_table_fails_closed(self):
        s={'id':'laser','table':'laser','columns':{'SN':'serial'},'key_columns':[],'dedup_mode':'content','trim_strings':True}
        db=MagicMock(); c=db.cursor.return_value.__enter__.return_value
        c.fetchone.side_effect=[('laser',m.identity_contract(s),0),('laser',),None]
        with self.assertRaisesRegex(ValueError,'Registered destination table is missing'): m.MySQLStore(db).prepare(s)
        self.assertFalse(any(call.args[0].startswith('CREATE TABLE') for call in c.execute.call_args_list))
