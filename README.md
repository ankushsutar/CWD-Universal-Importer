# V9.8 — Named destinations and three-worker machine windows

Start with `QUICK_START.txt`. See `MACHINE_WINDOWS.md` for the new mapping and scheduling options. Existing V9.7 field-mapped MySQL, all-column schema/key discovery, API, Excel/CSV, reconciliation, reset guard and transactional ingestion are retained.

The automatic AOI config now maps `t_boards` to `AOI_MAIN` and `t_faults` to `AOI_FAULTS` with fresh source IDs. Existing destination tables are left untouched. Both AOI configurations use a 60-second fetch window and 300-second cooldown; the original AOI view import remains enabled, as before. Disable it if you only need the physical tables. Other machines retain ordinary polling (`window_seconds: 0`, `cool_seconds: 0`). Maximum three actual worker processes, reused across queued machines. Timing settings are machine-level, not API historical window parameters.

# V9.7 — Automatic composite integer key support

Upgrade from V9.6. See AUTO_TABLES.md for configuration and limitations. AOI_ALL_TABLES.json is enabled; existing AOI view configuration is unchanged and can be disabled if no longer needed. t_faults uses all three declared key fields, not content-based hashes. t_boards single-key identity is unchanged.

# V9.6 — Automatic SQL table discovery

New: use `"tables": ["t_boards", "t_faults"]` for all-column imports. See [AUTO_TABLES.md](AUTO_TABLES.md) for requirements, migration, storage representation and limitations. V9.5 supervisor, mapped SQL, file and API ingestion are retained. The optional AOI_ALL_TABLES.json starts disabled.

---

# V9.5 — AOI deployment visibility and recovery diagnostics

Both AOI workers are enabled in the bundled AOI.json. Production uses the existing full_scan unique_integer identity; faults use the existing grouped_integer full_scan identity and AOI_01_Main_Fail_v2. Both date filters are disabled; historical 2025 timestamps are eligible. FaceGate and all machine JSONs and .env are unchanged from V9.4. No automatic table deletion, identity override, checkpoint reset, or source writes.

New: explicit V9.5 startup and health release marker, separate Docker image tag 9.5, WAITING status for newly enabled and re-enabled sources before their first processing attempt, throttled identical SQL progress logs, and read-only diagnostics covering both AOI sources independently. Diagnostics list configured and available source fields, first/latest cursor/date (where available), up to 100 source tables/views, destination state and a small source page. They do not output credentials. A bounded result does not guarantee a cheap query on a complex view.

Start: stop the old Compose project from its own folder, back up the destination, extract V9.5, retain other local settings, then run `docker compose up -d --build`. Check logs for `V9.5 independent workers` and both AOI configuration IDs. Run `docker compose exec importer python /config/Diagnose_AOI.py` if either source remains empty or missing. No separate machine login is required. Native Windows: `.\Start.cmd`.

The V9.4 package already validated both AOI configurations; the user's missing fault table cannot be attributed to a confirmed code defect without live evidence. New monitoring makes the worker state visible, but does not guarantee the table can be provisioned or that the source views expose more than 109 records. Existing source identity safeguards remain. Do not drop tables/checkpoints. Keep ZIP private; it includes credentials. The local suite ran 199 tests: 195 passed, 4 live MySQL tests skipped. Docker, live AOI, MySQL integration, Windows SMB and sustained throughput remain unverified.

---
Historical release notes below (superseded startup instructions):

# V9.4 — AOI grouped fault views

The supplied AOI production settings match the user's latest working full_scan configuration. Existing production and FaceGate identities are retained. The second view is enabled with new source ID `AOI-01.master_v2` and destination `AOI_01_Main_Fail_v2` to avoid taking over a possibly registered legacy destination. Old tables and checkpoints are never deleted. Do not combine the tables without reconciliation.

New opt-in `cursor_validation: grouped_integer` works for MySQL views in `full_scan` mode only. The original integer board ID orders pages, but is not the record identity. A page never splits an equal-board-ID group: it stops before the group or fetches that complete group with a bounded query. `max_group_rows` (default 5000, maximum 20000, at least batch_size) limits oversized groups; an overflow blocks the page without advancing the checkpoint. The next full scan starts at the beginning after reaching the end. Source queries remain read-only. Transaction, audit, supervisor and regular SQL/API/file paths remain unchanged.

Content hashes use all mapped fields, not just DBBoardID. Distinct mapped faults for the same board are stored separately, identical mapped records collapse, and a change to mapped values creates a new identity (not an in-place update). Identical but genuinely separate events require a real unique fault identifier to distinguish them. Missing optional fields become NULL; DBBoardID and ComponentID must exist. Changes to the mapped fields in grouped mode are guarded because they change hashes. Full scan does not automatically detect database resets; explicit generations remain available, but should not be changed without review. A mutable or filtered view is not a snapshot across all pages and can change between cycles; subsequent scans revisit it. Deleted source rows are not deleted in the destination. Large view scans may be expensive despite bounded pages. Verify actual MySQL source semantics and load before production use.

Stop V9.3, back up destination and control tables, extract V9.4, retain other local machine configurations/credentials and run `docker compose up -d --build` or ` .\Start.cmd` on Windows. Keep this archive private. A change to a previously registered production sync mode can still require controlled identity migration; V9.4 assumes the user's stated working full_scan registration. No live AOI, Docker or MySQL testing was possible. The local suite ran 194 tests: 190 passed, 4 opt-in live-MySQL tests skipped. Group paging was additionally exercised using SQLite, not actual AOI MySQL.

---

Previous release notes follow for reference.

# V9.3 — AOI SQL read recovery

**Upgrade:** Stop the previous importer, back up the destination database and control tables, extract V9.3, merge any other locally modified machine configurations, then run `docker compose up -d --build` (or `.\Start.cmd` on Windows). The supplied FaceGate and `.env` are unchanged from V9.2. Keep this archive private. AOI production is enabled; the fault view remains disabled. The supplied AOI uses the same existing ID, table, cursor and reset anchor as V9.2. No automatic deletion, generation change, or source identity override.

## New SQL controls

- `read_timeout_seconds`: per-table source socket read timeout (5–600, default 15). AOI uses 60 seconds and a 300-second worker timeout. This does not guarantee faster execution or a total query deadline; the worker timeout is the hard cycle deadline.
- `missing_column_policy: "null"`: optional missing source fields are projected as SQL NULL. `required_columns` lists source fields that must exist. Cursor, date-filter field and saved reset anchors are always required. Use explicit stable `reset_anchor_fields` for opt-in nullable fields. Existing values are not overwritten in incremental mode. Default remains strict.
- `log_progress: true`: report fetched, eligible, excluded, cursor and affected counts; idle logs are hourly. `_cwd_machine_status.detail` also shows current progress, even when the latest reconciliation table still describes a prior nonempty batch. Affected rows are not necessarily unique inserts; `_cwd_import_summary` is authoritative for new/known counts.
- `replay_token: "aoi-recovery-v93-1"`: triggers a single checkpoint replay on a successful nonempty page. Keep it unchanged after starting. Any new token or date filter change can trigger another replay. It preserves the identity/hash and guard; an existing reset latch still blocks unsafe replay. It may re-read all visible historical data. For AOI the date filter is disabled as last requested. Replays are bounded per page but can still be expensive for large views.
- `Diagnose_AOI.py`: read-only diagnostics from the importer container, no separate AOI login necessary. `docker compose exec importer python /config/Diagnose_AOI.py` (or `.venv\Scripts\python.exe Diagnose_AOI.py`). Reports registry, saved checkpoint, guard, status, reconciliation, next sample and latest source ID/time. A view can still perform expensive underlying work even for a LIMIT query; run the diagnostic once as needed, not continuously. No source or destination writes.

The AOI view must expose a stable unique integer DBBoardID. `selectedfaultview` may have repeated IDs; no unsafe cursor bypass or composite-key support is included. A filtered view may not expose all physical machine history, and a missing or changed anchor can still trigger RESET_BLOCKED. Do not reset the generation or delete checkpoints unless a verified database reset requires it. No live AOI, MySQL, Docker, SMB or sustained ingestion benchmark was possible here.

## Previous V9.2 reference (superseded deployment defaults above)

# V9.2 — AOI SQL view compatibility

Deployment-specific `.env` and FaceGate/AOI JSONs are included. Keep this archive private: it contains real database credentials. FaceGate is enabled with the working 3600-second window and dynamic end time. AOI remains disabled, as requested. Other machine configurations are retained from the distributed V9.1 package, not from your locally edited installation.

## AOI compatibility

- `source_type: "view"` and `cursor_validation: "unique_integer"` explicitly opt into view support. Verify that the source really is a view and its selected cursor is a non-null, unique, stable, increasing integer. Physical tables still require the original single-column integer PRIMARY KEY.
- A page reads batch_size + 1 rows to detect duplicates at the boundary; only batch_size rows may be committed. Duplicate, null or invalid IDs stop the page before its checkpoint advances. The current checkpoint and reset anchor are checked for duplicate IDs. This is not a global uniqueness proof or a guarantee against late-arriving lower IDs. A view may require expensive sorting/materialization; check the query plan on the AOI server.
- The AOI board view uses DBBoardID and the reset anchor fields DBBoardID and TestTime (assumed stable; verify). Existing SQL guard/checkpoint and destination hashes are unchanged. Source ID and destination table identity checks remain in force; an existing incompatible registration is not automatically overwritten.
- Legacy MySQL: if START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY fails with error 1064 or 1235, retry without READ ONLY. Source statements remain read-only (SELECT/SHOW), but the fallback is not server-enforced read-only. Use a SELECT-only source account. Snapshot consistency requires transactional underlying tables, e.g. InnoDB.
- The supplied `id -> source_id` mapping is retained for both AOI views. If `id` is absent, remove that mapping from production JSON before enabling. Verify all columns on the source.
- `selectedfaultview` stays disabled; its date filter is disabled because no mapped date column was supplied. Enable only after proving its own integer `id` is unique and stable; DBBoardID alone is not sufficient when multiple faults belong to one board. Composite cursor support is NOT implemented.

## Read-only preflight on the source AOI server

```sql
USE aoidatav4;
SELECT VERSION();
SHOW CREATE VIEW selectedboardview;
SHOW COLUMNS FROM selectedboardview;
SELECT DBBoardID, COUNT(*) AS n FROM selectedboardview GROUP BY DBBoardID HAVING COUNT(*) > 1 LIMIT 10;
SELECT DBBoardID FROM selectedboardview WHERE DBBoardID IS NULL LIMIT 1;
```
Run duplicate/null checks off-peak; a view may scan many rows. Verify ID monotonicity and underlying indexes. Set machine-level enabled=true only if checks pass. Do not change source schema. Incremental mode does not capture updates to existing rows or lower-ID late arrivals; use full_scan only when a stable unique cursor exists and load is acceptable.

## Upgrade and registry protection

Stop old importer and back up `erp_machine_data` including every `_cwd_*` table. Extract V9.2. Merge only additional local machine changes/credentials; keep the supplied FaceGate and AOI changes. Do not delete or reset existing data/checkpoints, including FaceGate. If AOI reports identity mismatch after enabling, compare the registry, SQL state, SQL guard, and destination data. An existing registration from an earlier source table/cursor must be restored or migrated deliberately. If uncertain, use a new source/table ID after reconciliation, not a blind reset. The importer never drops tables. The AOI date filter still starts 28-11-2026.

# Historical release notes (V9.1 and earlier; use V9.2 instructions above)

## V9.1 — FaceGate response compatibility

See `API_CONNECTOR.md` for the V9.1 patch settings, rejection accounting and upgrade instructions. Local regression: 165 tests, 161 passed, 4 live MySQL tests skipped. The live device and Docker build were not tested here.

# V9 update — HTTP API machine connector

See [API_CONNECTOR.md](API_CONNECTOR.md) for the new configurable REST connector, FaceGate example, request windows, and production limitations. The following V8 documentation remains applicable to file and MySQL sources.

# CWD Universal Importer V8 — supervised workers, SQL reset guard and health

V8 is based on the original V7 release. File parsing, snapshots, header mapping, date filters, deduplication, record enrichment, file checkpoints, audit counts and failure recovery remain unchanged. SQL page selection and transaction behaviour remain the same, with an added durable reset guard and a new hash namespace ONLY for explicitly approved reset generations. The original generation-0 hashes and destination tables are preserved. No new Python packages or external services. No demo files or records are shipped.

## Start (one command)

1. Stop V7 in its OLD directory (`docker compose stop` or Ctrl+C). **Back up mes including every _cwd_* table.** Extract V8 into a new directory. Copy your customized machine JSON files and extra source passwords, keeping source IDs, tables and identity settings unchanged.
2. Start from V8:

```powershell
docker compose up -d --build
```

Native Windows / VS Code alternative: ` .\Start.cmd` (without the leading space). Run only one deployment. V9.2 `.env` uses the supplied current `erp_machine_data` credentials, `127.0.0.1:3306` and Docker host `host.docker.internal`. The existing database must be reachable. Keep this ZIP private and use a restricted destination account for production. No mandatory `.env` setup. Laser is enabled, coating and SQL template disabled until configured.

The default Docker bind maps `C:/Data MES` to `/data/laser`, read-only. The host directory must exist. On a different Docker host, set `CWD_LASER_HOST_PATH` in `.env` to the real host path (e.g. `/mnt/laser`). Other SMB shares must be mounted on the host and exposed in Compose; native Windows uses UNC paths. A host mount failure can prevent container startup before Python runs. Docker mount changes require container recreation. Machine JSON changes do not.

## 1. Independent supervised workers

V9.8 reuses at most three isolated worker processes. Each cycle gets its own destination connection and per-source advisory lock. The supervisor retains the original database-wide advisory lock and coordinates configuration reload. The machine queue allows one in-flight table per machine ID. Optional timed leases control when new fetch cycles can begin. See MACHINE_WINDOWS.md. `CWD_MAX_WORKERS=3` is the default and hard upper bound; lower positive values can be used, and an older value greater than three is capped at three. Changing this startup setting requires restart. Worker cycle timeouts and rollback protection remain active.

Edit any `Machine_config/*.json` and save. The supervisor checks the directory about every 2 seconds (subject to supervisor/DB operations). Add/remove/disable/edit takes effect without restarting the service. A changed source worker is stopped and recreated; committed records persist and uncommitted transactions roll back. Unchanged workers retain their file-scan/retry state. Network warnings still use the existing one-hour default limiter. Worker crash/timeout warnings are separately rate-limited. No raw rejected-record backup has been added.

New optional processing field, alongside V7 parameters:

```json
"processing": {
  "poll_seconds": 10,
  "retry_seconds": 60,
  "warning_interval_seconds": 3600,
  "batch_size": 500,
  "max_files_per_cycle": 20,
  "timeout_seconds": 600
}
```

`timeout_seconds` limits a complete source cycle (not per row/file). 10–86400 seconds, default 600. The SQL template uses 120. For very large Excel files, allow sufficient time for snapshot and atomic file transaction, or the file could repeatedly time out. The V7 file transaction is intentionally not split. On shutdown the supervisor stops workers; OS socket closure causes the database to roll back incomplete transactions. Previously committed records remain safe on retry. Worker-owned scratch directories are removed on normal exit/timeout where possible. A hard host/container kill can leave scratch directories in the volume; clean orphan `cwd-worker-*` directories only when every importer using that volume is stopped. No automatic deletion of original machine files.

## 2. SQL reset detection and controlled recovery

This guard is automatic for **incremental immutable SQL logs** with a single-column integer PRIMARY KEY. It uses a destination control table `_cwd_sql_guard`, with one row per SQL source/table, and saves generation, committed high-water ID, anchor fingerprint, anchor field list, and reset latch. For each incremental page with a known high-water ID, it runs two bounded indexed source reads: the highest primary key and the exact previous anchor row. It does not count or scan all source rows. Then the existing `WHERE id > last_id ORDER BY id LIMIT batch_size` paging proceeds. The guard reads and page are taken in a read-only repeatable-read snapshot (consistent for InnoDB). High-water never decreases merely because a date-filter change replays older rows. The guard and cursor are written in the same transaction as the data and V7 reconciliation; a rollback also rolls back the new guard/checkpoint.

**When source max is below the saved high-water, the table becomes empty, the saved anchor is missing, or its content changes:** pause that SQL table with `RESET_BLOCKED`, preserve checkpoint and historical records, persist the latch (including across application restart), and continue other sources. This is deliberately fail-closed: resetting the cursor automatically could conflate newly reused IDs with old records. A retention purge that removes the high-water anchor also triggers review. Normal purges of older IDs do not block if the anchor remains. Source table/field/permission failures remain existing error paths.

A per-table SQL config field controls approved generations (not global machine level):

```json
"reset_generation": 0
```

Optional `reset_anchor_fields` is a list of **original source column names**, including the cursor column. Prefer immutable event fields such as primary key, serial number and event timestamp. Defaults to all mapped source columns, ordered deterministically. Example (replace actual names):

```json
"reset_generation": 0,
"reset_anchor_fields": ["id", "serial_number", "event_time"]
```

Choose these before initial V8 guard registration. Existing persisted anchor fields are retained when extra columns are added without an explicit anchor change. Removing/changing saved anchor fields in the same generation is blocked; do not rotate a generation just to change a mapping. Using only the ID weakens reset detection. Incremental sources should not change their anchor values after insertion. Use existing `full_scan` mode for mutable masters; automatic reset detection does **not** apply to full-scan tables because normal row changes/deletions can be legitimate. Explicit generation rollover is still supported there if required.

### After a genuine confirmed database reset

1. Open `Monitoring.sql` or inspect `_cwd_sql_guard` and `_cwd_machine_status` for the affected source. Verify the machine really reset (not a temporary purge, incorrect connection, field change, or wrong database). Preserve its original data and back up destination.
2. Verify the source now represents a new generation without overlapping old historical rows; review the date filter. If retained rows overlap, reconcile or use a reliable event identity before approving the new generation.
3. In the affected `tables` entry, increase `reset_generation` by exactly one, e.g. `0` → `1`, and save. No service restart. Existing IDs and destination table names must stay unchanged. On its next successful page/empty transition the new generation and checkpoint commit atomically; paging starts from the oldest available ID in the new generation, subject to date filter. V7 hashes remain unchanged for generation 0. Later generations salt hashes with the generation; reused IDs become separate records, and `_cwd_file` adds `#generation=N` to distinguish them. Do not decrease or reuse generations. No old data is overwritten or deleted by this procedure.

This does not reconstruct lost source rows or detect every possible reset. If a reset reproduces the identical anchor ID AND selected field values, it can evade the guard. Late-arriving IDs below the cursor and IDs allocated but committed out of order remain limitations of the V7 increasing-ID contract. For truly high assurance, use a source-provided epoch/immutable event ID or a separately reconciled change stream. The initial V8 migration adopts V7's raw checkpoint and establishes its first anchor; a reset that regrew past the checkpoint BEFORE the first V8 anchor cannot reliably be distinguished from valid data. Do not downgrade to V7 after a generation rollover: V7 does not know the generation namespace. Restore from a consistent backup for rollback of such an upgrade.

## 3. Docker and full health

```powershell
docker compose ps
docker compose exec importer python healthcheck.py --details
```

For strict acceptance (all enabled sources online): `docker compose exec importer python healthcheck.py --strict --details`. Strict exits nonzero for degraded or waiting state. The normal Docker health check reports service readiness: supervisor heartbeat current, destination DB checked and advisory lock held (when configuration exists). It does NOT mark the service unhealthy solely because one machine is offline; that would cause unnecessary whole-service restarts. `--details` prints service state, destination health, configuration errors, active/maximum workers, per-source state, queue/running duration and last cycle/success timestamps (Unix UTC seconds). `HEALTHY` = all configured sources currently online; `DEGRADED` = healthy service with source/config issues (including NO_FILES, TIMEOUT, WORKER_CRASH, RESET_BLOCKED); `UNHEALTHY` = destination/lock failure; `WAITING` = no enabled source; `STALE`/`STOPPED` = heartbeat not current/explicit stop. A source may report its prior last observed status during an active scan; running duration and freshness are provided. MySQL `Monitoring.sql` exposes status age because the database status table cannot update while DB or importer is down. Health is not a guarantee that a machine is producing its expected quantity.

Native Windows: `.venv\Scripts\python.exe healthcheck.py --details` from V8. Uses OS temp path unless `CWD_HEALTH_FILE` is set.

Docker check interval 30s, stale threshold 300s. A separate in-process watchdog observes supervisor progress and exits the process on a supervisor stall (default 180s, `CWD_WATCHDOG_SECONDS`, range 30–3600); Docker `restart: unless-stopped` can then restart the container. A normal unhealthy label does not automatically restart Docker. Destination outages are retried, not restart-looped. A worker timeout is handled locally by the supervisor. Watchdog cannot recover a frozen host or suspended process, and native Windows relies on the supervisor/process termination rather than Docker restart. All actual Docker restart/host behaviour remains to be accepted on the user's host.

## 4. 40 lakh+ weekly SQL records

4,000,000/week averages about 6.6 records/second. Default 500 rows/10s allows up to roughly 50 rows/second per source before query/commit/scheduling overhead. For catch-up consider `batch_size: 2000`, `poll_seconds: 5`, `timeout_seconds: 120`, after measuring machine and central MySQL load. Source cursor MUST be indexed as its integer single-column PK. Use an immutable growing ID and SELECT-only credentials. Reset guard adds at most two bounded index reads per incremental cycle after initial registration. No full-table COUNT is added. Monitor data reconciliation, checkpoint lag, central DB CPU/IO, storage and MySQL transaction latency. Existing V7 `full_scan` mode is not intended for a 4-million-row growing event log. V8 still uses V7's file snapshot/re-read method for Excel/CSV. Do not infer actual throughput from configured limits or the SQLite experiment.

## 5. Acceptance and known limitations

Local tests: see `TEST_RESULTS.txt`. A synthetic indexed SQLite table with 4 million rows was exercised to verify the query pattern; this is not a MySQL ingestion/load benchmark. No live MySQL or Docker binary was available locally, and Windows/SMB hardware was not available. Four real-MySQL tests are provided as opt-in acceptance tests. To run against the isolated disposable database, not mes:

```powershell
docker compose -f compose.test.yaml up --build --abort-on-container-exit --exit-code-from tests
docker compose -f compose.test.yaml down -v
```

Before unattended deployment verify real reset/generation rollover, real Docker watchdog/restarts, actual Windows SMB timeout/reconnect, concurrent transactions and lock behaviour, actual 4-million-plus weekly load and burst/catch-up, and a 72-hour pilot with source-to-destination reconciliation and tested backup restore. No claim of zero data loss for records deleted before capture, indistinguishable reset/late IDs, or unavailable source data. Existing V7 content-based dedup limitations, unit-level failure ledger and data-type choices remain. No new raw quarantine, CSV-offset algorithm, extra connector or frontend was introduced.

Use `REFERENCE_V7.md` as historical reference for existing mappings, date filters, reconciliation, file ingestion and source setup; its serial scheduling/startup statements describe V7 and are superseded by this document. `Monitoring.sql` includes all V7 queries plus reset status. No manual setup SQL is required for V8 control tables; the destination account needs the V7 privileges plus CREATE/SELECT/INSERT/UPDATE on the new guard table.
