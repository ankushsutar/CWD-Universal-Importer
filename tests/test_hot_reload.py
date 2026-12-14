import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import cwd_importer.importer as m
class ReloadTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / 'Machine_config'
        self.root.mkdir()
        self.monitor = m.ConfigMonitor(self.root)
        self.log = patch.object(m, 'log').start()
        self.addCleanup(patch.stopall)
        self.addCleanup(self.tmp.cleanup)
    def write(self, name, **overrides):
        config = dict(id=name, table=name, path='data', columns={'SN':'serial','Start Time':'start_time','END Time':'end_time'})
        config.update(overrides)
        (self.root / (name+'.json')).write_text(json.dumps(config))
    def active(self):
        return {s['id']:s for s in self.monitor.reload()['sources']}
    def test_empty_add_edit_disable_delete_without_restart(self):
        self.assertEqual(self.active(), {})
        self.write('laser')
        self.assertEqual(set(self.active()), {'laser'})
        self.write('laser', path='another folder')
        self.assertEqual(self.active()['laser']['path'], str(self.root.parent/'another folder'))
        self.write('coating')
        self.assertEqual(set(self.active()), {'laser','coating'})
        self.write('laser', enabled=False)
        self.assertEqual(set(self.active()), {'coating'})
        (self.root/'coating.json').unlink()
        self.assertEqual(self.active(), {})
    def test_invalid_file_isolated_and_recovered(self):
        self.write('laser'); self.write('coating')
        (self.root/'laser.json').write_text('{')
        self.assertEqual(set(self.active()), {'coating'})
        self.write('laser')
        self.assertEqual(set(self.active()), {'laser','coating'})
    def test_duplicate_sql_column_isolated(self):
        self.write('laser', columns={'Start Time':'end_time','END Time':'end_time'})
        self.write('coating')
        self.assertEqual(set(self.active()), {'coating'})
        self.assertIn('repeated SQL column', self.monitor.issues['laser.json'])
    def test_duplicate_table_or_id_pauses_both(self):
        self.write('laser'); self.write('coating', table='LASER'); self.write('other')
        self.assertEqual(set(self.active()), {'other'})
        self.write('coating', id='LASER')
        self.assertEqual(set(self.active()), {'other'})
    def test_duplicate_json_keys_rejected(self):
        (self.root/'laser.json').write_text('{"id":"one","id":"two"}')
        self.assertEqual(self.active(), {})
        self.assertIn('Duplicate JSON key', self.monitor.issues['laser.json'])
    def test_disabled_and_unrelated_non_json_files(self):
        self.write('laser', enabled=False)
        (self.root/'random.txt').write_text('ignored')
        self.assertEqual(self.active(), {})
        self.assertEqual(self.monitor.issues, {})
    def test_packaged_machine_configs(self):
        with patch.dict(m.os.environ, {"CWD_CONTAINER":"1"}):
            active, issues = m.machine_configs(m.ROOT/'Machine_config')
        self.assertEqual(issues,{})
        self.assertEqual(set(active),{'LASER_01.json','FACEGATE_API.json','AOI.json#1','AOI.json#2','AOI_ALL_TABLES.json#1','AOI_ALL_TABLES.json#2','AOI_2.json#1','AOI_2.json#2'})
        self.assertEqual(active['LASER_01.json']['columns']['Start Time'],'start_time')

if __name__ == '__main__': unittest.main()
