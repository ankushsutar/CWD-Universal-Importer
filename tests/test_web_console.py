"""Password-free dashboard and fixed port regression checks."""
import json
import threading
import unittest
from unittest.mock import patch
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from http.server import ThreadingHTTPServer
from cwd_importer import web_console
class ConsoleTests(unittest.TestCase):
    def test_fixed_port(self):
        with patch.object(web_console, 'settings', return_value={'CWD_WEB_PORT':'8080','CWD_WEB_PASSWORD':'old-password'}), patch.object(web_console,'ThreadingHTTPServer') as factory:
            web_console.server()
            factory.assert_called_once_with(('127.0.0.1',8032),web_console.Handler)

    def test_no_login(self):
        srv=ThreadingHTTPServer(('127.0.0.1',0),web_console.Handler)
        t=threading.Thread(target=srv.serve_forever,daemon=True); t.start()
        base=f'http://127.0.0.1:{srv.server_port}'
        try:
            with urlopen(base+'/',timeout=3) as response:
                self.assertEqual(response.status,200)
                self.assertIn(b'CWD',response.read())
                self.assertIsNone(response.headers.get('WWW-Authenticate'))
            with patch.object(web_console,'status',return_value={'machines':[]}):
                with urlopen(base+'/api/status',timeout=3) as response:
                    self.assertEqual(json.load(response),{'machines':[]})
            with patch.object(web_console,'mutate',return_value={'success':True}) as mutate:
                req=Request(base+'/api/machine',data=b'{"machine_id":"AOI-01","enabled":false}',headers={'Content-Type':'application/json','X-CWD-Control':'1'})
                with urlopen(req,timeout=3) as response:
                    self.assertTrue(json.load(response)['success'])
                mutate.assert_called_once_with('/api/machine',{'machine_id':'AOI-01','enabled':False})
                with self.assertRaises(HTTPError) as cm:
                    urlopen(Request(base+'/api/machine',data=b'{}',headers={'Content-Type':'application/json'}),timeout=3)
                self.assertEqual(cm.exception.code,403)
        finally:
            srv.shutdown(); srv.server_close(); t.join(timeout=3)
