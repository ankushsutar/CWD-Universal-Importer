"""One-command V10 launcher: supervised connectors + management + read-only pull API."""
import os, threading, sys

def main():
    os.environ['CWD_V10']='1'
    from . import importer, web_console, reporting_api
    if '--check-config' in sys.argv: return importer.main()
    stop=threading.Event(); server=web_console.server()
    threading.Thread(target=server.serve_forever,daemon=True,name='web-console').start()
    threading.Thread(target=reporting_api.worker,args=(stop,),daemon=True,name='reporting-sender').start()
    print(f'V10 management console: http://127.0.0.1:{server.server_port} (no login)',flush=True)
    try: return importer.main()
    finally: stop.set(); server.shutdown(); server.server_close()

if __name__=='__main__': sys.exit(main())
