V10.3 HTTP compatibility update

Mumbai endpoint: http://122.170.117.56:50000/api/manufacturing/ingest
Stop importer, extract patch into existing folder containing compose.yaml, replace matching files, then run docker compose up -d --build. Open http://localhost:8032, Reporting API, stop delivery if active, edit URL and paste existing Mumbai API key, select sources, save, test, start.

HTTP sends API keys and data without encryption. HTTPS remains supported with normal certificate validation. No credentials are embedded. No database or machine configuration changes.
Tests: 2 sender unit tests passed; JavaScript syntax passed; local HTTP integration against v721 receiver passed (simulated machine data, two sources, authentication and checkpoint recovery). Actual public endpoint and Docker build not tested.
