"""First-run database setup only; never overwrite an existing .env."""
import getpass
from pathlib import Path
from dotenv import set_key

ROOT = Path(__file__).resolve().parent
path = ROOT / '.env'
if not path.exists():
    print('First startup: enter existing MySQL connection details. Credentials are saved in .env.')
    host = input('MySQL host [127.0.0.1]: ').strip() or '127.0.0.1'
    port = input('MySQL port [3306]: ').strip() or '3306'
    if not port.isdecimal() or not 1 <= int(port) <= 65535:
        raise SystemExit('Invalid MySQL port')
    user = input('MySQL username: ').strip()
    if not user:
        raise SystemExit('MySQL username is required')
    password = getpass.getpass('MySQL password: ')
    database = input('Existing database [mes]: ').strip() or 'mes'
    tmp = ROOT / '.env.first-run.tmp'
    try:
        tmp.write_text('', encoding='utf-8')
        for k,v in {'MYSQL_HOST':host,'MYSQL_PORT':port,'MYSQL_USER':user,'MYSQL_PASSWORD':password,'MYSQL_DATABASE':database}.items():
            set_key(str(tmp), k, v, quote_mode='always')
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)
    print('Saved .env. Starting importer.')

print('Use your existing source credentials in .env (for example AOI_01_PASSWORD).')
