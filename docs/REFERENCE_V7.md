# CWD Universal Importer V7 — Operational reliability

V7 extends the exact V6 package with four new MySQL control tables and per-machine processing controls. Existing source identities, record hashes, date filters, and file/SQL checkpoints are retained. No existing machine records are deleted or rehashed. No new third-party dependencies. No demo records are shipped. The bundled laser is enabled; coating and the SQL template are disabled. The supplied `.env` uses the requested `root`/`root`, database `mes`; keep it private and replace these credentials with a restricted production account.

## Start in one command

Stop V6, back up `mes` (including all `_cwd_*` tables), extract V7 in a new directory and copy your customized `Machine_config` JSON files and extra `.env` source credentials. Keep IDs/table names/identity settings unchanged. Then:

```powershell
docker compose up -d --build
```

Or in native Windows/VS Code: ` .\Start.cmd` (without the leading space). Do not run both simultaneously. The included Compose file maps `C:/Data MES` read-only to `/data/laser`; that host directory must exist. For other host paths or SMB shares, use the V6 deployment instructions below. Docker Desktop must allow those mounts. A host-level mount failure can prevent container startup before Python can catch it. The application requires an existing reachable MySQL database.

## Per-machine configuration (optional, live reload)

Add this object to any machine JSON; omitted fields use defaults:

```json
"processing": {
  "poll_seconds": 10,
  "retry_seconds": 60,
  "warning_interval_seconds": 3600,
  "batch_size": 500,
  "max_files_per_cycle": 20
}
```

| Parameter | Meaning | Range |
|---|---|---|
| poll_seconds | Normal source scan cadence, approximate, after scheduler gets control | 1–86400 |
| retry_seconds | Delay for an unavailable source or unchanged failed file | 1–86400 |
| warning_interval_seconds | Minimum repeated warning spacing per source/file warning key | 60–86400 |
| batch_size | Destination insert batch; SQL max rows fetched per table per cycle | 1–5000 |
| max_files_per_cycle | Max attempted due files per file source per cycle; rotate eligible list to avoid starvation | 1–10000 |

A changed file can be retried sooner than the retry delay. `rescan_seconds` (existing top-level file setting, default 3600) still controls periodic re-audits of unchanged successful files. For MySQL tables, machine-level processing defaults are inherited; individual `tables` entries can override them with their own `processing` object. The legacy per-table `batch_size` still works; table `processing.batch_size` wins. File count limit does not truncate a file or drop rows. The application remains a serial scheduler, not a parallel worker pool. Long scans, a blocked SMB filesystem call or a large file transaction can delay other sources. Changing processing parameters does not invalidate file checkpoints or hashes. Changing date filters still causes safe replay as in V6. No-date machines: set `"date_filter": {"enabled": false}` or omit the date filter entirely.

## Monitoring in MySQL

Open `Monitoring.sql` in MySQL Workbench. The four new tables are automatically created with InnoDB under the existing advisory lock. The destination account must have SELECT, INSERT, UPDATE, CREATE, ALTER (existing migration), and DELETE on the resolved-failure control table for retention. Do not change control tables manually. Table sizes: one status row per observed source/table, one summary row per encountered file or SQL table, one failure row per failed unit, one aggregate per source/day. Summary and daily rows are retained; resolved failure rows are pruned after 30 days (up to 1000 per hourly run); pending failures never expire automatically.

### `_cwd_machine_status`

ONLINE = most recent source scan successful without current warning or pending failure. OFFLINE = source path/SQL connection unavailable. NO_FILES = reachable path without matching files. WARNING = current scan warning or outstanding failure unit. ERROR = source validation/SQL page failure. CONFIG_ERROR = invalid JSON or mapping. PAUSED = removed/disabled previously observed source. Each SQL table has its own status and shared machine_id. Unknown invalid JSON gets a synthetic ID beginning `!`; it is marked paused once the issue disappears. A never-enabled configuration has no status row until observed. `last_success_utc` denotes a healthy scan, not necessarily newly inserted rows. `files_seen` is matched paths; `units_processed` is attempted files/nonempty SQL pages in that cycle. A stopped importer or unavailable destination cannot refresh this table; always check `updated_utc` and compare age with the configured interval and expected scan duration. Status updates occur after the associated data transaction. This is import health, not proof that a machine is producing data.

### `_cwd_import_summary` and `_cwd_import_daily`

Per-file latest snapshot, or latest nonempty SQL page. `rows_seen = new_rows + known_rows + date_excluded + rejected_rows + ignored_rows`. Header itself is not counted. Ignored includes blank rows, repeated headers and all-null mapped rows; known includes already imported identities and duplicates within the same batch (including records enriched or updated under V6 rules). `affected_rows` is the MySQL driver count, not the number of new records. Batch lookup of destination hashes is done inside the transaction to classify each row. Reconciliation assumes the registered importer is the only writer to its destination tables; do not let other applications insert or delete their rows. The snapshot may be a safe captured prefix of a live growing file, not its future total. `count_complete=0` means unread/partial remainder or a date-skipped filename; a NULL count is unknown, not zero. COMPLETE means the observed snapshot was processed; it does not mean the source cannot change. PENDING means retry needed; FAILED means an attempted unit failed and its data transaction did not commit (or commit outcome could not be confirmed); DATE_SKIPPED means an out-of-range filename was excluded without opening it. Rejected rows count the identified bad records, not the unknown unread remainder. Optional missing headers are still nullable warnings, not rejected records. Daily aggregates count successfully committed scan observations by UTC ingestion day; repeated scans can add known, rejected and excluded observations again. `new_rows` counts new identities committed by V7 on that day, not event-date production totals. Historical V6 imports are not backfilled into these aggregates. No fabricated counts for unread files.

### `_cwd_failed_records`

A persistent **unit-level retry ledger** (one row per file or SQL table, not a raw row backup). Stores sanitized failure category, count of identified rejected rows when known, up to 20 row references/reason examples (logical record number or source ID), first/last failure timestamps, attempt count and resolution status. Unreadable file/header/page failure is recorded after rollback, with unknown rejected count. Valid tolerant file rows, their reconciliation and pending ledger update commit atomically; incomplete file checkpoint is not advanced. Failed SQL pages roll back in full and keep their previous cursor. Fix the original file, source data or JSON mapping; the next eligible scan retries. Successfully rechecked complete units are marked RESOLVED. If records were deleted from source or the date policy changed, RESOLVED means the current source is readable under the current policy, not proof that deleted/excluded historical rows were recovered. A removed failed file remains pending until it is restored/reprocessed. Retain source files until failures are resolved and independently reconciled. No raw failed payload is stored, so lost/deleted source data cannot be reconstructed. The terminal can contain source error details; protect logs.

## Safety and acceptance testing

- Data writes, reconciliation counts, daily aggregate, retry-ledger updates and checkpoint advance occur in the same InnoDB transaction for successful file/SQL-page processing. An audit failure rolls back that unit. Failed-unit logging occurs in a separate transaction after rollback; if destination is unavailable it cannot be logged there until retry. Existing hashes make replay safe for the configured identity.
- Content dedup cannot merge a partial event whose later values change the hash; use a stable event key for new configurations. Changing identity on registered sources is blocked.
- Existing V6 limitations remain: SQL integer single-column primary key, incremental only for immutable increasing-ID logs, full-scan for mutable tables; no automatic source deletions, no forced SMB timeout, no automatic table takeover or schema conversion. Excel must eventually become readable. No direct SMB client or new source connectors were added. Large snapshots/transactions can consume disk/time; assess load on your real machines.
- No Docker executable, live MySQL server or real Windows/SMB machine was available in the authoring environment. Local tests are Python tests with actual temporary Excel/text fixtures and transactional doubles, not proof of MySQL SQL execution. See `TEST_RESULTS.txt` for actual results. Run the disposable live integration tests before production:

```powershell
docker compose -f compose.test.yaml up --build --abort-on-container-exit --exit-code-from tests
docker compose -f compose.test.yaml down -v
```

Use this separate test Compose file only; it creates a disposable `cwd_test` database and does not mount `mes`. Test fixture data is generated only during tests, never imported by production startup. Also verify actual SMB mount/permissions, legacy `.xls`, continuous writes, DB connection loss, backup restore, performance and multi-day production reconciliation. A successful Docker healthcheck alone is not acceptance testing. Do not certify the deployment until real integration and pilot checks pass.

---

## V6 reference — retained date-filter and deployment instructions

The following original V6 reference describes unchanged behavior. For startup, processing controls and monitoring use the V7 instructions above.

# CWD Universal Importer V6 — Event-date controlled import

V6 retains V5's file snapshots, tolerant optional headers, retry/rollback, SQL source support, live JSON reload and Windows/Docker deployment. The bundled laser and coating configurations now use an inclusive 28 November 2026 cutoff. Coating and the illustrative MySQL source remain disabled. No demo files or changes to existing record hashes.

## Quick start

1. Stop the old importer (`docker compose stop` in its old directory). Back up `mes` including all `_cwd_*` tables. Extract V6 into a new folder.
2. Copy any customized machine JSONs and extra source credentials. Add the date filter below to customized JSONs; the application does not silently impose a cutoff on old configurations. The included `.env` retains the requested local database credentials. Keep it private and use a least-privilege account for production.
3. Make sure `C:\Data MES` exists. Start with `docker compose up -d --build`, or ` .\Start.cmd` on Windows. Do not run both.
4. Check logs (`docker compose logs -f --tail=100 importer`) and compare selected source events against destination records. Before rollout, run the disposable integration suite described below.

## Per-machine date filter

Add this object alongside `columns` in a file machine JSON (the field is the **destination mapping name**, not the Excel header):

```json
"date_filter": {
  "enabled": true,
  "source": "column",
  "field": "start_time",
  "from_date": "28-11-2026",
  "to_date": null,
  "timezone": "Asia/Kolkata"
}
```

For the coating machine use `event_time`. Set `from_date` to the desired inclusive start date (DD-MM-YYYY or YYYY-MM-DD); null `to_date` means no end date, or set a date for an inclusive upper bound. `enabled: false` disables the filter. Save JSON; the next poll reads it automatically. No restart. The cutoff uses the actual event date, not Windows file creation/modification time or import time. The parser accepts ISO and day-first date/time text, native Excel/SQL date/datetime types, and day-first text with AM/PM. A timezone-aware value is converted to the configured zone; naive timestamps are assumed already local. For unusual date text, set `format` to a Python strptime pattern, e.g. `%d/%m/%Y %H:%M:%S`. Native date cells do not need a format. A clock-only value or raw Excel serial number without a date format cannot prove the event date.

If files have time-only rows but the filename contains the correct production date, explicitly use filename mode instead (only if every event belongs to the named date):

```json
"date_filter": {
  "enabled": true,
  "source": "filename",
  "from_date": "28-11-2026",
  "to_date": null,
  "filename_regex": "(?P<date>\\d{4}_\\d{2}_\\d{2})",
  "format": "%Y_%m_%d"
}
```

This matches `2026_11_28.csv`. No fallback to modification time. Missing/ambiguous date headers block the affected file, and malformed or blank event dates stay pending in tolerant mode; other valid file rows are committed. Old rows are excluded, not treated as errors. A stricter cutoff never deletes rows already in MySQL. Moving a cutoff earlier triggers safe replay and uses the same V5 record identity. If you already imported 27 November records, they remain; apply a date filter in reports or independently review a cleanup. Do not manually delete checkpoints or alter identities.

## SQL sources

Place `date_filter` inside an individual SQL `tables` entry, using the mapped destination date field. A top-level machine filter is inherited by each table unless that table supplies its own object (use `{"enabled": false}` for undated master tables). V6 adds a nullable `date_filter_hash` column to `_cwd_sql_state` under the existing advisory lock. Back up before the automatic migration; the destination account requires ALTER permission. An unchanged filter resumes the existing cursor. Changing/enabling/disabling a filter replays from the beginning in bounded primary-key pages, with unchanged hashes. Excluded rows advance the cursor only in the same successful transaction as included rows; invalid dates cause a page rollback and retry, so correct the source date or mapping rather than silently losing events. SQL still reads selected fields only; filtering happens client-side so invalid dates are not silently hidden by SQL WHERE conditions. For mutable dates, late commits or older IDs, use the existing full_scan mode when configuring a new source. Existing identity contracts prohibit changing sync mode in place. Source deletes are not propagated.

## Release validation and limits

The local regression tests cover the original V5 behavior and new date filtering. See TEST_RESULTS.txt. Docker, a live MySQL server and real Windows SMB shares are not available here; this release is production-oriented but not production-certified until those tests pass in the actual environment. Run `docker compose -f compose.test.yaml up --build --abort-on-container-exit --exit-code-from tests` for disposable integration testing (no production DB mounts); then `docker compose -f compose.test.yaml down -v`. Review V5 caveats below: content-mode hashes cannot merge later changes without a stable key, Excel must be readable, SMB can block until OS timeout, and SQL incremental mode assumes an increasing integer PK and immutable append-only events. Use a dedicated destination account, rotate the root password, and restrict file access. Existing historical data remains untouched.

---

## Previous V5 reference and detailed deployment instructions

# CWD Universal Importer V5 — Resilient File & MySQL Importer

## Quick start — choose ONE deployment

**Upgrade:** Stop the previous V3/V4/V4.1 instance (for Docker, run `docker compose stop` from the OLD project directory). Back up the central `mes` database (including the three `_cwd_*` tables) and retain any customized machine JSONs and source passwords. The included `.env` already has the requested local MySQL settings; do not overwrite it with the example. Keep source IDs, destination tables, selected identity fields, relative file names and dedup modes unchanged. Add `container_path` to your custom file configs if deploying in Docker. Do not run any two versions simultaneously. V5 adds no destination schema migration beyond V4 and does not change existing hash identities. V4 adds a `provisioning` column to `_cwd_source_registry`; it does not delete or rehash records. Do not downgrade to V3 against a migrated registry without restoring the backed-up schema/data or arranging a compatible rollback.

### Docker (Linux containers, Docker Compose v2)

1. Install Docker with the Compose plugin (Docker Desktop on Windows, or Docker Engine on Linux). The actual `.env` is already included with the requested local MySQL credentials and `mes` database. Change the credentials if your server changes. Keep this archive private. No database service is created in the production Compose file; use your existing `mes` database. The Docker process is non-root UID/GID 10001. On Linux make sure this account can read `.env`, `Machine_config` and mounted data, e.g. assign a restricted group and group-read permissions (do not make secrets world-readable).
2. On Windows, ensure `C:\Data MES` exists and contains your actual machine files. The production Compose file already binds it directly to `/data/laser` read-only. No override file is required. A missing host bind directory prevents container creation; Docker Desktop must have access. For Linux or another host path, adjust the bind source in `compose.yaml`. For SQL-only use, remove the laser-specific bind and disable its JSON.
3. From this project directory run:

```sh
docker compose up -d --build
```

Subsequent launches can use the same command; building is necessary when Python code/dependencies change, not when editing machine JSONs. Status/logs/stop:

```sh
docker compose ps
docker compose logs -f --tail=100 importer
docker compose stop
```

The container is restarted by Docker after process exits/host restart (unless deliberately stopped). `init: true` and SIGTERM handling permit graceful completion of the current file transaction or SQL page; after 180s Docker may force termination, and MySQL rolls back any uncommitted transaction. The heartbeat is updated after each completed cycle. An idle configuration can be healthy; a source-specific warning or configuration error does not make the entire service unhealthy. A central connection failure or stale heartbeat does. Docker health status is not an automatic restart mechanism by itself, nor a guarantee every machine has synced. Inspect logs and checkpoints. Increase `CWD_HEALTH_MAX_AGE` for large scans and `stop_grace_period` if needed. Logging rotates at 5 MB x 3 files. No HTTP port or privileged container is needed.

### Container file paths and network shares

Windows example, in `Machine_config/LASER_01.json`:

```json
"path": "C:\\Data MES",
"container_path": "/data/laser"
```

Native Windows uses `path`; Docker uses `container_path`. Docker cannot directly open Windows drive letters or UNC paths. The default Compose configuration mounts the project `data/` directory read-only at `/data`. The main `compose.yaml` also directly binds the existing local Windows laser directory `C:\Data MES` at `/data/laser` read-only. The empty `data/laser` directory is a mountpoint for the nested bind. Docker Desktop must have access; no override is necessary. A missing host path fails startup instead of silently creating an empty directory. For other local directories add analogous read-only mounts, or stage the files into `data/<machine>` on the host. New JSON files are reloaded without restarting, but changes to Docker mounts require container recreation (`docker compose up -d`); staging a new subfolder in an existing mount does not.

For SMB shares such as `\\10.0.1.249\test file`, mount the share on the **host** with a read-only authorized account. For Linux, install `cifs-utils`, create `data/coating`, then (example, adjust the credential path and SMB version to your environment):

```sh
sudo mount -t cifs '//10.0.1.249/test file' "$PWD/data/coating" -o credentials=/etc/cwd/coating.smb,ro,vers=3.0,uid=10001,gid=10001,file_mode=0440,dir_mode=0550
```

Protect the credentials file (root-owned, mode 0600). Mount before starting the container; if a mount is replaced, recreate the container to ensure it sees the new mount. On Windows Docker Desktop, use a locally accessible folder populated by an authorized SMB sync if direct bind mounting a network share is unsupported. Host mounting/staging is external to the importer. Verify the directory really contains machine data; a detached mount that leaves a readable empty folder cannot be distinguished from a legitimately empty machine folder. SMB filesystem calls can still block until the OS returns an error. This release intentionally retains the single sequential import engine, rather than introducing multiple processes or queues. Use monitoring and host SMB timeout settings in deployment.

### Central MySQL from Docker

Inside Docker, `127.0.0.1` is the container itself. V4 maps a loopback destination host to `host.docker.internal`. A remote `MYSQL_HOST` IP/hostname is unchanged. If MySQL runs in another container, join the same Docker network and set `CWD_DOCKER_MYSQL_HOST` to that service hostname in `.env`. Ensure MySQL listens on a reachable interface, allows the importer account from the correct host/network, and firewall permits the connection; do not expose MySQL publicly. Source database hosts must be real machine IPs or reachable hostnames, not container loopback. TLS CA paths must exist inside the container (e.g. `/config/certs/ca.pem`). The source MySQL account should have SELECT only. No secrets are baked into the image. Configure CA-based TLS where supported. Dependencies use compatible version ranges; for a controlled deployment, freeze/scan the exact resolved image and dependency set after acceptance testing, and deploy the tested image digest.

### Testing and acceptance

Local test command (Windows virtual environment):

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

Check configuration without touching the database: `./Start.cmd --check-config` on Windows (PowerShell: `.\Start.cmd --check-config`); inside running Docker: `docker compose exec importer python /app/importer.py --check-config`. Windows setup may prompt for `.env` before the check.

Run the **isolated disposable** MySQL integration test with Docker:

```sh
docker compose -p cwd-importer-test -f compose.test.yaml up --build --abort-on-container-exit --exit-code-from tests
docker compose -p cwd-importer-test -f compose.test.yaml down -v
```

The test service uses a temporary `cwd_test` database, not `mes`, and exposes no ports. The included fixture exists only in the test process, not production configs. See TEST_RESULTS.txt for the rerun of the local regression suite and package configuration checks. Docker and MySQL server executables were not available in the build environment, and installing missing PyMySQL/xlrd dependencies was unavailable. Docker build, actual SQL execution, legacy .xls parsing, Windows startup, real SMB outages and production network/permission checks have **not** been verified here. The existing local tests exercise xlsx/CSV/TXT processing, simulated transactions, warnings and SQL queries. Run the disposable suite plus a pilot using one real machine and a separate test database before production use. No claim of exhaustive bug-free operation or security audit.


## Start (Windows)

Extract to a NEW folder, e.g. `C:\CWD\Universal_Importer_V5`. Stop the previous importer (Ctrl+C) before switching. The included actual `.env` is already configured for your local `mes` database. Retain additional machine-source password variables if needed. Do not copy the old config.json or sample_files.

From the new folder in VS Code PowerShell:

```powershell
.\Start.cmd
```

Or double-click Start.cmd. Python 3.10+ must already be installed. First startup creates a virtual environment and installs missing libraries (pip needs network access or a configured package cache). If .env is absent, it asks for the MySQL host, port, user, password (hidden) and existing database (default mes). Subsequent launches skip installation if dependencies import successfully and do not ask for credentials. The database must already exist. MySQL user needs SELECT, INSERT, UPDATE, CREATE and ALTER permissions within that database, (including ALTER on the importer registry for the V4 additive migration). Use a restricted account, not root. A remote MySQL server should use TLS with a trusted CA (MYSQL_SSL_CA in .env). Do not share .env or commit it to version control. Restart is necessary for changes to the Python code/dependencies; machine JSON changes do NOT need restart. Connection details are loaded again on new database connections; restart is recommended when changing database credentials, and do not switch databases mid-operation.

## Machine_config

Every machine has one JSON file. Only *.json is read. The file name is for organization; `id` is the persistent identity. Do not change it after import. Each enabled source must have its own unique id and table name, compared case-insensitively. Absolute Windows paths use escaped backslashes in JSON. Relative paths resolve against the application directory, not the Machine_config folder.

- LASER_01.json: enabled, taken from your screenshot: C:\Data MES, LESER-02, LASER_01_Machine; Start Time and END Time mapped to distinct columns. Confirm the actual path and headings match your file.
- COATING_01.json: disabled, real previously configured source. Change enabled to true after checking its path and headers. No demo source or sample data included.

Example: copy an existing machine JSON, choose a unique id/table, set path and columns, and save. New and edited machine JSONs are automatically detected before the next poll. Default polling delay is 10 seconds after the last scan finishes. Long scans and database retries can extend the time. Invalid configurations pause only the affected machine(s) and recover after correction. Disable with `"enabled": false`, or remove the JSON file; previously imported data is retained. An in-progress import is allowed to finish before reloading configuration. The importer reads from machine files only, never changes them.

Supported file extensions: xlsx, xlsm, xls, csv, tsv and delimited txt. Text files need a consistent header/delimiter (auto/comma/semicolon/tab/pipe). `sheet` is zero-based index or name. `header_row` is one-based. `recursive` enables subfolders. `encoding` is configurable (utf-8-sig default). `columns` maps source headers to different SQL column names; case, Unicode compatibility characters and runs of whitespace in headers are normalized. SQL columns are LONGTEXT to support mixed machine formats without guessing data types. Formula results in Excel are read from cached values. Numeric Excel cells cannot preserve formatting-only leading zeros. Batch size is 500. V5 captures private disk snapshots instead of waiting for every file to settle. Changed files are rescanned with the original row hashes. On startup and at the periodic audit interval, even an unchanged file is reread. Normal polls skip unchanged, successfully processed files.

## V5 file recovery — automatic for existing machine JSONs

No new mandatory configuration. The default `tolerant: true` handles the following:

| Situation | V5 behavior |
|---|---|
| Optional configured header missing or ambiguous | Store available fields; absent or ambiguous fields are SQL NULL, not invented values. Log a warning. |
| All mapped headers missing, required header missing, or key header missing | Do not import an unidentifiable file. Retry. |
| Missing required value, short row, nonempty excess CSV cells, invalid encoded row | Import other valid rows; leave this file's checkpoint unadvanced and retry. |
| Extra unselected columns, trailing empty CSV separators, repeated identical header | Ignore safely. |
| Continuously growing text file | Snapshot the byte prefix at the captured size; verify the prefix if the source grows during the copy. Parse only the snapshot, including complete records. |
| Recent or growing text file ends mid-line or mid-character | Defer the unfinished tail, import its valid prefix, leave the checkpoint unadvanced. |
| Excel workbook locked, invalid ZIP, replaced or truncated during capture | Do not commit that workbook; retry. A complete snapshot can be imported even if the original changes afterward. |
| Individual file locked/disappeared | Warn and continue processing the remaining files. |
| No matching files | Warn initially and at most hourly; check the folder, patterns, and recursive setting. |
| Same size and timestamp even though content changed | Re-read on startup and periodic audit (3600s default); hash-identical rows remain deduplicated. |
| DB batch, commit or checkpoint failure | Roll back the transaction where possible; on connection loss, reconnect and replay using the same identity hashes. A lost commit acknowledgement is handled by replay, not by assuming the commit failed. |

Data-quality problems are not SQL transaction failures. In tolerant mode, valid records from a partly malformed file are committed together, but an incomplete/malformed file does not get a new successful checkpoint. A later pass replays it, deduplicates valid rows, and retries the rejected rows. A failed SQL batch/checkpoint rolls back the entire file transaction. There is no DELETE or UPDATE on machine sources. Source files are never edited. Invalid rows must remain accessible or be corrected at their source for the importer to recover them; warnings are not a permanent rejected-row archive.

**Optional machine JSON settings** (add only when needed; hot-reloaded):

```json
"tolerant": true,
"required_headers": ["SN"],
"header_aliases": {"SN": ["Serial Number", "Serial No"]},
"require_final_newline": false,
"multiline_csv": true,
"encoding_fallbacks": [],
"rescan_seconds": 3600,
"recursive": true
```

- `required_headers` uses original names in `columns`, not SQL names. Missing required headers block the file; missing required values reject individual rows. All configured key columns are always required. The bundled laser/coating configs require `SN` and scan subfolders. If a particular machine legitimately lacks SN, choose a different reliable identifying header or remove that requirement deliberately.
- `header_aliases` is optional; each original header maps to explicit alternative spellings. No fuzzy matching. Overlapping aliases are rejected. If more than one matching header is present, the importer does not guess.
- For a continuously appended CSV/TXT file that always terminates finished rows with a newline, set `require_final_newline: true`. Default false also allows complete old exports without a final newline. A writer that pauses mid-record for longer than five seconds and produces a syntactically valid unterminated row cannot be distinguished from a finished old export unless the newline requirement is enabled. Multiline quoted CSV fields are supported by default. Set `multiline_csv: false` only for machines whose records are guaranteed one physical line each; a malformed quote then affects only that line. With multiline mode, a broken quote can make the remaining boundaries ambiguous, so stop at the error and retry instead of inventing record boundaries.
- BOM-marked UTF-8/16/32 is recognized. `encoding_fallbacks` is an explicitly chosen list, e.g. `["cp1252"]`; don't guess unknown encodings. Invalid bytes are not silently replaced. `.xls` still needs xlrd. A malformed Excel archive cannot be repaired automatically.
- `rescan_seconds` is 60–86400, default 3600. Audits reread historical files, so use an appropriate interval for large directories. Same-size/same-time changes are detected at audit, not necessarily immediately. Unchanged failed files retry after 60 seconds; changed files can be retried earlier. Warnings are initially logged and throttled per file or offline source to at most hourly within a running process.
- Set `tolerant: false` for the original strict whole-file behavior when a machine must have all headers and rows valid.

**Identity limitation:** content mode hashes every mapped value, including NULL. An incomplete record and a later complete version are different content hashes; there is no reliable way to merge these across files without a stable event identity. Existing content-mode sources keep their original hashes; no silent key migration or fuzzy merge is attempted. For a NEW source/table, configure a true unique event key (not SN alone unless guaranteed unique). Stable-key mode or append-only `file_row` mode can fill previously NULL fields without adding a duplicate for the same identity. Do not change a registered source's key/dedup mode in place. For existing content-mode historical data, a migration must be designed from the actual machine data and backed up first.

**Disk:** the Docker Compose service has a writable `importer_scratch` volume at `/scratch` for private snapshots; normal processing deletes snapshots automatically. It does not hold production records or checkpoints. Allow local disk space at least equal to your largest machine file plus headroom. A forced kill may leave an old `cwd-snapshot-*` directory in scratch; clean it only when the importer is stopped. Native Windows uses its normal temporary directory. Windows files and shared directories remain read-only. File snapshots reduce but cannot eliminate races from exporters that rewrite content in place without reliable filesystem metadata or locking; an atomic rename or completed-export convention remains best for Excel. Offline SMB calls still depend on the OS network timeout.

## Deduplication

1. Default content mode with empty key_columns: identical selected values across files are inserted once. Appending new rows to daily files is supported; changed files are rescanned and only new identities inserted. Identical genuine events cannot be distinguished without a key or row mode.
2. Set key_columns to an array of **destination column names** that truly identify an event. Blank key values are rejected row by row in tolerant mode. Existing records with the same key are not duplicated: previously NULL fields can be filled by a later valid reading, but existing non-NULL values are not overwritten. Stable explicit keys allow adding non-key columns to the schema.
3. file_row mode with no key columns: preserves repeated identical rows by relative filename/sheet/row. Only for append-only files that never change row positions or reuse filenames; it does not deduplicate copied files with different names.

Identity-affecting edits (e.g., changing content-mode mapped fields or changing key columns) after registration are intentionally refused to prevent duplicate historical records or lost events. Use a new source ID and new table for a new identity contract, or restore the original mapping; do not delete registry/checkpoint data. Other supported changes reload automatically, including path, patterns, enable/disable. Existing unrelated MySQL tables are never taken over or dropped. Old demo tables, if any, are not automatically deleted. This version reuses V1 registry, checkpoint and row hashes for unchanged source identities and mapping. For previously imported real sources, copy the original mapping and identity settings exactly into one JSON per machine before enabling.

## Verify

In MySQL Workbench connected to the correct database:

```sql
SHOW TABLES;
SELECT * FROM LASER_01_Machine ORDER BY _cwd_imported_utc DESC LIMIT 20;
```

Internal tables `_cwd_file_state` and `_cwd_source_registry` are used by the importer. Do not manually clear them. The importer uses an advisory lock per database during scans and transactional batch inserts. Run only one instance against a database. No recurring disk logs; console logs report config changes, import counts and new errors. Ctrl+C stops the service. This is a foreground process; it must stay running. For automatic Windows login startup, set up Task Scheduler separately if required.

## Tests

`python -m unittest discover -s tests -v` from the application directory with dependencies installed. TEST_RESULTS.txt records the current local regression results. Database tests use mocks or a transactional test double unless the opt-in disposable MySQL suite is enabled. Windows Start.cmd and actual MySQL connectivity/permissions have not been executed in the build environment. Verify with your server and source files before relying on production ingestion.


## Network availability and MySQL source machines

Existing machine JSONs are backward compatible; retain your actual customized JSON files and .env when upgrading and stop the old importer first. Missing/disconnected paths or file I/O errors and unavailable MySQL source connections are handled as WARNING, immediately on first failure and at most once per hour per machine during a process run. The affected machine is retried after 60 seconds (subject to scan duration); a recovery message is logged after success. Other machines continue after the failed operation returns. Windows SMB calls can block until the OS network timeout; the importer does not guarantee hard real-time isolation or a hard SMB timeout. MySQL source connections have 5s connect, 15s read, and 5s write socket timeouts. Invalid machine JSON and database/schema errors are isolated; missing or malformed file data generates throttled warnings. A locked individual file does not block its siblings once the OS returns an error. No demo rows or active fake machine are included.

Copy `Machine_config/MYSQL_MACHINE.json`, rename it for the machine, set actual connection settings and table mappings, then set enabled to true. The template is intentionally disabled. Source password is added in the existing central `.env` as `MACHINE_01_PASSWORD='actual_password'`; use a different variable for each source account as needed. `password_env` points to the variable name. Do not put credentials in JSON. Set connection.ssl_ca to the trusted server CA file if remote TLS is available. Use a source account with SELECT only on required tables; do not use a privileged machine account. The machine must allow remote MySQL connections from the importer computer and firewall must permit its port. The destination account retains V2 required privileges, including CREATE for the new `_cwd_sql_state` table.

A MySQL machine JSON has a connection object and a tables array. Each table gets a stable id, source_table, destination table, cursor_column, sync_mode, batch_size, and columns (exact source field name -> destination field name). The cursor must be mapped and must be the actual single-column integer PRIMARY KEY; source metadata and fields are verified before reading. Use a unique machine id and table ids; the combined id is stored as `machine.table_id`. Each destination table must be unique. Run these read-only commands on the source in MySQL Workbench to discover the correct fields and key:

```sql
SHOW TABLES;
SHOW FULL COLUMNS FROM your_table;
SHOW INDEX FROM your_table;
```

- `incremental`: intended for append-only tables with monotonically increasing, immutable IDs in commit order. First run imports existing records in bounded pages; subsequent reads fetch IDs greater than the committed checkpoint. No OFFSET or SELECT *. An empty page changes nothing. Rows inserted late with lower IDs, edits to existing IDs, ID resets or reused keys are not detected reliably by this mode. For such sources use full_scan from the outset.
- `full_scan`: repeatedly scans ordered primary-key pages from the beginning, upserting changed fields into the existing row. A checkpoint resets after an empty page. Changes and late lower-ID inserts are picked up on a later completed pass. It is eventual reconciliation, not an atomic mirror; continuous growth faster than scanning can delay a pass. Source deletes are deliberately never propagated. Use for small or moderately sized mutable tables. Neither mode supports composite/string primary keys, SQL Server, PostgreSQL, views without a verified integer PK, joins, binary BLOB fields or arbitrary SQL; those need a separate connector/identity design. Source IDs must not be reused to represent unrelated events. Destination values are stored as LONGTEXT (including dates/numbers), NULL stays NULL and empty SQL strings stay empty. No timezone transformation. `_cwd_file` records source database/table; `_cwd_row` is 0 for SQL. `_cwd_imported_utc` is initial insert time, not update time.
- One bounded page per table per cycle (500 rows default, range 1–5000); default cycle waits 10s after processing. On successful destination commit, records and per-table cursor are committed together. A failed transaction does not advance the cursor. `affected` is MySQL affected-row count, not necessarily count of new records (full_scan updates may count as two). Existing file-based identity hashes and checkpoint schema remain unchanged. SQL mode/source identity changes are blocked after registration; choose a new source id/table for incompatible changes. Additional non-key columns are allowed; incremental mode does not backfill historical rows. Full_scan eventually fills them. Do not delete checkpoints or modify internal tables. Existing unrelated destination tables are not overwritten.

Live configuration reload remains unchanged. Save JSON changes, wait for the next cycle (or source retry delay), no restart. Source credentials are read on each new source connection. A code upgrade from V2 does require one restart.

Tests use mocks for the MySQL client and destination transaction, not a live server. Real source schemas, permission settings, Windows SMB behavior and production MySQL compatibility need validation. MySQL source data cannot be assumed correct until the key and mapping are verified against actual machine schemas.
