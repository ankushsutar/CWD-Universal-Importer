import datetime as dt
import json
import os
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from cwd_importer import erp_push
from cwd_importer.sql_source import SourceUnavailable


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        if 'FROM `_cwd_erp_state`' in sql:
            self._rows = [self.conn.state] if self.conn.state else []
        elif 'information_schema.TABLES' in sql:
            self._rows = [(self.conn.table_name,)] if self.conn.table_exists else []
        elif 'SHOW COLUMNS' in sql:
            self._rows = [('_cwd_hash',), ('_cwd_imported_utc',), ('_cwd_file',), ('DBBoardID',), ('BoardName',)]
        elif 'FROM `AOI_MAIN`' in sql:
            self._rows = list(self.conn.source_rows)
        elif 'INSERT INTO `_cwd_erp_state`' in sql:
            self.conn.state = (params[1], params[2], params[3], params[4])
            self._rows = []
        else:
            self._rows = []

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class FakeConn:
    def __init__(self, table_exists=True, source_rows=None):
        self.table_exists = table_exists
        self.table_name = 'AOI_MAIN'
        self.source_rows = source_rows or []
        self.state = None
        self.executed = []
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


class TestERPPush(unittest.TestCase):
    def test_example_config_valid_when_enabled(self):
        raw = {
            'id': 'ERP-AOI-MAIN',
            'enabled': True,
            'source_table': 'AOI_MAIN',
            'columns': {'DBBoardID': 'board_id', 'BoardName': 'board_name'},
            'api': {
                'url': 'http://10.0.0.199:8080/api/method/cwd_mes.api.ingest_machine_event',
                'method': 'POST',
                'delivery_mode': 'single_event',
                'headers_env': {'Authorization': 'ERP_API_TOKEN'},
                'allow_insecure_auth': True,
                'success_path': 'message.status',
                'success_values': ['success', 'duplicate_ignored'],
            },
        }
        cfg = erp_push.validate_target(raw)
        self.assertEqual(cfg['id'], 'ERP-AOI-MAIN')
        self.assertEqual(cfg['api']['method'], 'POST')
        self.assertEqual(cfg['api']['delivery_mode'], 'single_event')

    def test_validation_rejects_insecure_auth_and_reserved_table(self):
        base = {
            'id': 'ERP-1',
            'source_table': 'AOI_MAIN',
            'api': {
                'url': 'http://erp.local/api/push',
                'headers_env': {'Authorization': 'ERP_TOKEN'},
            },
        }
        with self.assertRaises(ValueError):
            erp_push.validate_target(base)

        base['api']['allow_insecure_auth'] = True
        cfg = erp_push.validate_target(base)
        self.assertEqual(cfg['columns'], '*')

        bad_table = dict(base, source_table='_cwd_machine_status')
        with self.assertRaises(ValueError):
            erp_push.validate_target(bad_table)

    def test_duplicate_ids_rejected_in_erp_configs(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name in ('a.json', 'b.json'):
                (Path(tmp) / name).write_text(
                    json.dumps({
                        'id': 'SAME-ID',
                        'enabled': True,
                        'source_table': 'AOI_MAIN',
                        'api': {'url': 'https://erp.example.com/push'},
                    }),
                    encoding='utf-8',
                )
            active, issues = erp_push.erp_configs(tmp)
            self.assertEqual(active, {})
            self.assertEqual(set(issues), {'a.json', 'b.json'})

    def test_push_once_http_roundtrip_and_failure_isolation(self):
        received = []
        mode = {'status': 200, 'body': {'status': 'ok'}}

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get('Content-Length', 0))
                data = json.loads(self.rfile.read(length).decode('utf-8'))
                received.append((self.headers.get('Authorization'), data))
                self.send_response(mode['status'])
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps(mode['body']).encode('utf-8'))

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            target = erp_push.validate_target({
                'id': 'ERP-TEST',
                'enabled': True,
                'source_table': 'AOI_MAIN',
                'columns': {'DBBoardID': 'board_id', 'Payload': 'payload_b64'},
                'api': {
                    'url': f'http://127.0.0.1:{port}/ingest',
                    'method': 'POST',
                    'headers_env': {'Authorization': 'TEST_ERP_TOKEN'},
                    'allow_insecure_auth': True,
                    'success_path': 'status',
                    'success_value': 'ok',
                },
            })
            h1 = b'\x01' * 32
            h2 = b'\x02' * 32
            t1 = dt.datetime(2026, 12, 1, 10, 0, 0)
            conn = FakeConn(source_rows=[
                (h1, t1, 'aoi.t_boards', 101, b'raw'),
                (h2, t1, 'aoi.t_boards', 102, None),
            ])

            with patch.dict(os.environ, {'TEST_ERP_TOKEN': 'Bearer secret-123'}):
                # 1. Server returns HTTP 500 -> fails without advancing checkpoint
                mode['status'] = 500
                with self.assertRaises(SourceUnavailable):
                    erp_push.push_once(conn, target)
                self.assertIsNone(conn.state)

                # 2. Server returns 200 OK -> pushes 2 records and advances checkpoint to (t1, h2)
                mode['status'] = 200
                count = erp_push.push_once(conn, target)
                self.assertEqual(count, 2)
                self.assertEqual(conn.state[0], t1)
                self.assertEqual(conn.state[1], h2)
                self.assertEqual(conn.state[3], 2)

                auth, payload = received[-1]
                self.assertEqual(auth, 'Bearer secret-123')
                self.assertEqual(len(payload['records']), 2)
                self.assertEqual(payload['records'][0]['board_id'], 101)
                self.assertEqual(payload['records'][0]['payload_b64'], 'cmF3')
                self.assertEqual(payload['records'][0]['_cwd_record_id'], h1.hex())
        finally:
            server.shutdown()
            server.server_close()

    def test_erp_pusher_recovers_after_offline(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / 'erp.json').write_text(
                json.dumps({
                    'id': 'ERP-T1',
                    'enabled': True,
                    'source_table': 'AOI_MAIN',
                    'api': {'url': 'https://erp.example.com/push'},
                    'processing': {'poll_seconds': 5, 'retry_seconds': 60, 'batch_size': 10},
                }),
                encoding='utf-8',
            )
            logs = []
            pusher = erp_push.ERPPusher(tmp, logs.append)
            pusher.reload()
            conn = FakeConn(table_exists=False)
            pusher.step(conn)
            self.assertIn('ERP-T1', pusher.next_due)

            with patch.object(erp_push, 'push_once', side_effect=SourceUnavailable('ERP API connection or read failed')):
                pusher.next_due['ERP-T1'] = 0
                pusher.step(conn)
                self.assertIn('ERP-T1', pusher.last_error)

            with patch.object(erp_push, 'push_once', return_value=3):
                pusher.next_due['ERP-T1'] = 0
                pusher.step(conn)
                self.assertNotIn('ERP-T1', pusher.last_error)
                self.assertTrue(any('ERP RECOVERED ERP-T1' in line for line in logs))

    def test_single_event_cwd_mes_format_and_duplicate_ignored(self):
        received = []
        responses = [
            (200, {'message': {'status': 'success', 'event_id': 'ok-1'}}),
            (200, {'message': {'status': 'duplicate_ignored', 'event_id': 'ok-2'}}),
            (500, {'exc': 'boom'}),
        ]

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get('Content-Length', 0))
                data = json.loads(self.rfile.read(length).decode('utf-8'))
                received.append((self.headers.get('Authorization'), data))
                code, body = responses.pop(0)
                self.send_response(code)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps(body).encode('utf-8'))

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            target = erp_push.validate_target({
                'id': 'ERP-MES-AOI',
                'enabled': True,
                'source_table': 'AOI_MAIN',
                'columns': {
                    'TestTime': 'event_time',
                    'BoardName': 'work_context.board_serial',
                    'Result': 'quality.result',
                },
                'event_template': {
                    'schema_version': '1.0.0',
                    'event_type': 'production_count',
                    'source_mode': 'physical',
                    'machine_id': 'MAGICRAY_CUBE_D_01',
                    'quality': {'inspection_type': '3D_AOI'},
                },
                'api': {
                    'url': f'http://127.0.0.1:{port}/api/method/cwd_mes.api.ingest_machine_event',
                    'method': 'POST',
                    'delivery_mode': 'single_event',
                    'derive_production': True,
                    'pass_values': ['OK', 'PASS'],
                    'include_metadata': False,
                    'headers_env': {'Authorization': 'MES_TOKEN'},
                    'allow_insecure_auth': True,
                    'success_path': 'message.status',
                    'success_values': ['success', 'duplicate_ignored'],
                },
            })
            h1, h2, h3 = b'\x11' * 32, b'\x22' * 32, b'\x33' * 32
            t1 = dt.datetime(2026, 12, 7, 10, 0, 0)
            conn = FakeConn(source_rows=[
                (h1, t1, 'aoi', '2026-12-07 15:30:00', 'SN-001', 'OK'),
                (h2, t1, 'aoi', '2026-12-07 15:31:00', 'SN-002', 'NG'),
                (h3, t1, 'aoi', '2026-12-07 15:32:00', 'SN-003', 'OK'),
            ])
            with patch.dict(os.environ, {'MES_TOKEN': 'token key123:sec456'}):
                # Row 1 succeeds, row 2 returns duplicate_ignored (also accepted), row 3 fails HTTP 500
                with self.assertRaises(SourceUnavailable):
                    erp_push.push_once(conn, target)
            # Checkpoint must be saved at row 2 (h2), not lost and not advanced to h3
            self.assertEqual(conn.state[1], h2)
            self.assertEqual(conn.state[3], 2)
            self.assertEqual(received[0][0], 'token key123:sec456')
            self.assertEqual(received[0][1]['quality']['result'], 'PASS')
            self.assertEqual(received[0][1]['production'], {'delta_good_count': 1, 'delta_reject_count': 0})
            self.assertEqual(received[1][1]['quality']['result'], 'FAIL')
            self.assertEqual(received[1][1]['production'], {'delta_good_count': 0, 'delta_reject_count': 1})
            self.assertEqual(len(received[0][1]['event_id']), 36)
        finally:
            server.shutdown()
            server.server_close()
