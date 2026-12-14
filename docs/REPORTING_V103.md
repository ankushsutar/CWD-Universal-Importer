# CWD Manufacturing v721 / Universal Importer V10.3

## Architecture

Mysore machines → local Universal Importer and its existing MySQL database → outbound HTTP or HTTPS requests → Mumbai CWD Reporting API → `database/sqlite/manufacturing.db` → saved Production summaries.

Mumbai has a static/public IP; Mysore does not need a static IP, inbound NAT, VPN or publicly exposed importer port. The importer initiates every request and sends pages of already-collected records. This supersedes v720's Mumbai-initiated pull configuration. Local V10.2 pull URLs remain available in V10.3 for other consumers, but Reporting no longer polls them.

## Upgrade without replacing data

1. Stop Reporting and back up its application and SQLite database directory (including WAL/SHM files if present). Extract `CWD_Reporting_v721_Manufacturing_Patch.zip` into the existing root containing run.py. The patch includes v720 Manufacturing changes and is intended for v719 or v720. It contains no database files. Existing manufacturing tables, relationships and saved templates are retained. Legacy pull connectors are stopped; use Convert to API key on the existing connector if one already exists, to retain table IDs and safely replay with a fresh checkpoint.
2. Restart Reporting as usual; for Docker run `docker compose up -d --build`. The manufacturing schema upgrade runs on startup.
3. Stop Mysore Importer. Back up its local MySQL database, existing `.env`, and Machine_config directory. Extract `CWD_Universal_Importer_V10_3_Patch.zip` into the existing V10.2 directory containing Start.cmd. Do not replace your existing machine JSONs or `.env` with sample configuration. Restart using `Start.cmd` or `docker compose up -d --build` as appropriate. V10.3 adds an outbound worker and one MySQL control table; it does not replace existing machine tables.

## Mumbai: public API configuration

The only route that needs public reachability from Mysore is:

```
POST http://122.170.117.56:50000/api/manufacturing/ingest
```

HTTP is enabled for the requested endpoint. It exposes API keys and data to interception and tampering. Prefer HTTPS with a trusted certificate for the hostname or IP whenever possible. The app normally listens behind a reverse proxy at 127.0.0.1:8000. Set up HTTPS port 443 on the Mumbai firewall/router and proxy this exact path to Reporting; do not publish the entire financial app or the importer console solely for this integration. Example Nginx location **inside an existing valid HTTPS server block**:

```
location = /api/manufacturing/ingest {
    client_max_body_size 32m;
    proxy_pass http://127.0.0.1:8000;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto https;
    proxy_set_header Authorization $http_authorization;
    proxy_read_timeout 90s;
}
# On a dedicated ingest-only virtual host:
location / { return 404; }
```

Use your actual proxy/TLS configuration. Add rate limits at the proxy suitable for your expected load. Never log Authorization headers. If the existing Reporting site is exposed, audit its existing login configuration, replace default administrator passwords and set a strong unique `AUTH_SECRET` in the actual server/container environment before public exposure. Changing this secret invalidates existing browser sessions. These general v719 security/financial fixes are not included in this Manufacturing-only release.

Open **Manufacturing → Connector Config**, enter `Mysore Factory`, click **Generate API key**, copy the generated key, and click **Start**. If a legacy connector exists, convert that instead of creating a duplicate. The URL shown uses the browser's current origin; if you access the app locally, replace the origin with the public HTTP or HTTPS origin when configuring Mysore. The key is displayed once; only its SHA-256 digest is stored in Mumbai. Use a separate key for each independently operated importer/database. Rotate while stopped if necessary.

## Mysore: Importer

Open the local console at `http://localhost:8032` → **Reporting API** → Configure API. Paste Mumbai's public HTTP or HTTPS URL and the generated API key. Select only required machine tables (e.g. AOI main/faults, SPI, Pick & Place, Moulding). Set From Date if needed, batch size (default 500), and interval (default 60 seconds). Save, Test connection, then Start delivery. Existing machine collection must be running and successfully storing rows. The API key is stored in the importer MySQL configuration table; restrict local MySQL and console access. The console does not require login and should remain local-only. No public port is needed at Mysore.

The importer keeps local data and retries if Mumbai/network is unavailable; Mumbai owns the committed source cursor. The next cycle requests current checkpoints, so a lost acknowledgement cannot advance data past a committed batch. The same record identity is upserted, not inserted twice. If the exporter source list or date policy is edited, its cursor revision changes: stop delivery and receiving, reset affected existing source cursors in Mumbai, then restart both. Existing records are retained; filtering does not delete previously received rows. If the local MySQL database is rebuilt/reset, reconcile the source identities and sequence history before resuming against existing Mumbai tables. Do not share one connector key between unrelated importer databases.

## Production: two pages only

- **Summary** (default Manufacturing landing page): select saved report, choose From/To dates, view table and chart, export CSV. No report-definition controls. First saved summary is selected automatically.
- **Summary Builder** (edit/admin): select a base machine table, optional saved relationship, row grouping, column grouping, aggregation/value field, date range and chart type; Run report to preview, enter a template name and Save. The saved template is available on Summary immediately after reloading. Use date grouping for Daily Summary, hour grouping and date columns for Hourly Production; use the real machine quantity or distinct product/board identifier as appropriate.
- **Machine Tables**: preview imported fields, link tables using common identifiers, e.g. DBBoardID. One-to-many joins can multiply quantities; distinct base record counting avoids duplication per pivot cell. No demo records or assumed quantities.

## API contract (machine-only)

All calls use `POST /api/manufacturing/ingest`, `Content-Type: application/json`, `Authorization: Bearer <generated-key>`. Browser login is not needed for this exact route; all other Reporting routes retain normal access checks. Request body limit 32 MiB; maximum 5000 records per page; sender caps individual fetches at 500 rows. Reduce batch size for large records.

Test: `{"action":"test"}` → `{"ok":true,"enabled":true}` (enabled may be false).
Manifest: `{"action":"manifest","sources":["AOI-ALL.AOI_MAIN","AOI-ALL.AOI_FAULTS"]}` → `{"ok":true,"cursors":{"AOI-ALL.AOI_MAIN":null,"AOI-ALL.AOI_FAULTS":null}}` for first transfer. Subsequent calls return stored opaque cursors.
Page: `{"action":"page","cursor":null,"page":{"schema_version":"1.0","mode":"pull","source_id":"AOI-ALL.AOI_MAIN","machine_id":"AOI-ALL","table_name":"AOI_MAIN","record_count":1,"records":[{"record_id":"example-record-id","sequence":10,"event_date":"2026-12-05","event_time":"2026-12-05 10:00:00","data":{"DBBoardID":42}}],"next_cursor":"opaque-export-cursor","phase":"LIVE","has_more":false}}` → `{"ok":true,"next_cursor":"opaque-export-cursor"}`. Example payload only; importer generates real cursor/record values automatically. Records and checkpoint commit together. 401 invalid key; 409 stopped receiver; 422 malformed or outdated checkpoint; 413 oversized page.

## Validation

Reporting regression: 246 passed, 31 subtests passed. Importer regression: 248 passed, 5 skipped, 6 subtests passed, 2 legacy collection errors (`test_worker_fixture(pipe)` collected as a test without a fixture; also imported by test_v98_windows.py). New sender tests passed. Local HTTPS integration between real V10.3 sender HTTP client and Reporting ASGI/Uvicorn server passed using simulated source exports and a locally trusted test certificate. Production Mumbai network/TLS, real Mysore machine databases, and a sustained-load benchmark were not available. Check live connection and record counts before relying on production reports. Existing financial/security issues from v719 were not resolved in this release.
