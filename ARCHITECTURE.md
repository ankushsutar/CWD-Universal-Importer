# CWD Universal Importer (V9.8) — Architecture & System Overview

## 1. System Purpose & High-Level Architecture

CWD Universal Importer is a read-only, transactional data-ingestion daemon (Python 3.10+) that collects production, inspection, and attendance records from factory machines and writes them into a central **MySQL** database (`InnoDB`, `utf8mb4`).

It supports three source types configured via per-machine JSON files in [`Machine_config/`](Machine_config/):

1. **Files** (`.xlsx`, `.xlsm`, `.xls`, `.csv`, `.tsv`, `.txt`) — e.g., [`LASER_01.json`](Machine_config/LASER_01.json), [`COATING_01.json`](Machine_config/COATING_01.json)
2. **Remote MySQL** (physical tables & views, mapped or automatic all-column discovery) — e.g., [`AOI.json`](Machine_config/AOI.json), [`AOI_ALL_TABLES.json`](Machine_config/AOI_ALL_TABLES.json), [`MYSQL_MACHINE.json`](Machine_config/MYSQL_MACHINE.json)
3. **HTTP/JSON APIs** (time-windowed REST polling) — e.g., [`FACEGATE_API.json`](Machine_config/FACEGATE_API.json)

### Core Design Principles
- **Read-only on sources:** Never writes to or deletes source files, tables, or APIs.
- **Transactional & idempotent on destination:** Data rows, checkpoints, SQL reset guards, and reconciliation counts commit or roll back together in one InnoDB transaction.
- **Fail-closed:** Identity changes, schema conflicts, suspected SQL resets, malformed payloads, or missing required fields block advancement rather than risking silent data corruption.

---

## 2. Core File Map

| File | Responsibility |
| :--- | :--- |
| [`importer.py`](importer.py) / [`cwd_importer/importer.py`](cwd_importer/importer.py) | CLI entry point (`main`), JSON config validation & hot-reload (`ConfigMonitor`), file parsing/snapshotting, `MySQLStore` DDL/ingestion, and the `poll()` cycle engine. |
| [`cwd_importer/supervisor.py`](cwd_importer/supervisor.py) | Main loop, global DB advisory lock (`Coordinator`), `MachineQueue` window/cooldown scheduler, `Slot` worker process pool (max 3 workers), watchdog, and health file publisher. |
| [`cwd_importer/controls.py`](cwd_importer/controls.py) | `processing` parameter validation (`poll_seconds`, `batch_size`, `window_seconds`, `cool_seconds`, `timeout_seconds`, etc.) and per-source `Scheduler`. |
| [`cwd_importer/sql_source.py`](cwd_importer/sql_source.py) | Remote MySQL connector: mapped & automatic schema/key discovery, repeatable-read snapshot paging, unique/grouped view validation, and checkpointing (`_cwd_sql_state`). |
| [`cwd_importer/sql_guard.py`](cwd_importer/sql_guard.py) | Durable SQL reset detection & generation-salt hashing (`_cwd_sql_guard`). |
| [`cwd_importer/api_source.py`](cwd_importer/api_source.py) | HTTP(S) GET/POST JSON connector with time-windowed checkpoints (`_cwd_api_state`), overlap/delay handling, and blank-field rejection accounting. |
| [`cwd_importer/date_filter.py`](cwd_importer/date_filter.py) | Inclusive event-date filtering by column timestamp or filename regex, timezone-aware (defaults to `Asia/Kolkata`). |
| [`cwd_importer/audit.py`](cwd_importer/audit.py) | Operational accounting & reconciliation (`_cwd_machine_status`, `_cwd_import_summary`, `_cwd_failed_records`, `_cwd_import_daily`) and credential-safe error redaction (`safe_reason`). |
| [`cwd_importer/runtime.py`](cwd_importer/runtime.py) | Re-reads `.env` + environment variables (`settings()`) and resolves Docker host mapping (`host.docker.internal`). |
| [`bootstrap.py`](bootstrap.py) | First-run interactive `.env` creator for native Windows/CLI runs. |
| [`healthcheck.py`](healthcheck.py) / [`cwd_importer/healthcheck.py`](cwd_importer/healthcheck.py) | Reads `cwd-health.json` for Docker `HEALTHCHECK` and operator CLI (`--details`, `--strict`). |
| [`scripts/Diagnose_AOI.py`](scripts/Diagnose_AOI.py) | Read-only diagnostic tool for inspecting AOI source views, destination tables, checkpoints, and sample pages. |
| [`scripts/Monitoring.sql`](scripts/Monitoring.sql) | Operator SQL queries for inspecting status, reconciliation, failures, daily totals, SQL guard state, and API checkpoints. |

---

## 3. Process Architecture, Worker Pool & Scheduling (`supervisor.py`)

```text
+-------------------------------------------------------------------+
| Supervisor Process (importer.py -> supervisor.run)                |
|  - Holds global MySQL GET_LOCK('cwd-import-<hash>')               |
|  - Polls Machine_config/*.json every ~2s (hot reload)             |
|  - Runs Coordinator DB check & Audit.prune()                      |
|  - Publishes health JSON (cwd-health.json)                        |
|  - Watchdog thread (container mode): exits if loop stalls >180s   |
+-------------------------------------------------------------------+
        |                       |                       |
   [Pipe / spawn]          [Pipe / spawn]          [Pipe / spawn]
        v                       v                       v
+---------------+       +---------------+       +---------------+
| Worker Proc 1 |       | Worker Proc 2 |       | Worker Proc 3 |
| (max 3 total) |       | (reused pool) |       | (isolated     |
|               |       |               |       |  tempdir)     |
+---------------+       +---------------+       +---------------+
        |                       |                       |
        +---- Own MySQL conn + per-source GET_LOCK('cwd-worker-...')
```

- **Global & Per-Source Locks:** `Coordinator` holds a session-wide MySQL advisory lock (`cwd-import-...`). Each worker opens its own destination MySQL connection, verifies the supervisor still owns the global lock, and acquires a per-source advisory lock (`cwd-worker-...`).
- **Bounded Worker Pool (`CWD_MAX_WORKERS=3`):** At most 3 spawned worker processes exist at once. If there are more logical sources than workers, `assign_process()` borrows an idle worker process (`Slot.borrow()`) from another slot. Each worker caches up to 32 `ScanTracker` instances and preserves retry/warning/file-rotation state in `_worker_context`.
- **`MachineQueue` (V9.8 Window & Cooldown Scheduling):**
  - Groups sources by `machine_id` (case-insensitive) and allows **at most one in-flight table per machine** at a time.
  - Supports **ordinary polling** (`window_seconds: 0, cool_seconds: 0`) or **timed leases** (e.g., `window_seconds: 60, cool_seconds: 300` in `AOI.json` and `AOI_ALL_TABLES.json`).
  - When a machine's fetch window expires, it enters `DRAINING` (any in-flight SQL page, API call, or file transaction finishes atomically via cooperative `Deadline`), then enters `COOLDOWN`, freeing the worker for queued machines.
- **Fault Isolation:** Hard timeouts (`timeout_seconds`) or worker crashes terminate only that worker process and clean up its private scratch directory (`cwd-worker-*`); OS socket closure causes MySQL to roll back any uncommitted transaction.

---

## 4. Configuration & Hot Reload (`importer.py`, `runtime.py`)

- `ConfigMonitor` scans `Machine_config/*.json` every ~2 seconds.
- **Hot Reload:** Adding, editing, disabling, or removing a JSON file stops/recreates only the affected `Slot` without restarting the service. Changing central DB `.env` settings triggers a supervisor reconnect.
- **Conflict Rejection:** Duplicate `id`s, duplicate destination `table`s, or conflicting `window_seconds`/`cool_seconds` within the same `machine_id` pause all conflicting configs with `CONFIG_ERROR` in `_cwd_machine_status`.
- **Secrets:** Passwords and API auth headers are never stored in JSON; JSON references `.env` variable names via `password_env` or `headers_env`.

---

## 5. The Three Ingestion Connectors

### A. File Connector (`importer.py`)
- **Formats:** `.xlsx`/`.xlsm` (`openpyxl` read-only), `.xls` (`xlrd` on-demand), `.csv`/`.tsv`/`.txt` (`csv.reader` with BOM/encoding detection and auto-delimiter scoring).
- **Resilient Snapshotting (`tolerant: true`):** Copies the file prefix to a private temp directory, verifies size/mtime/SHA-256 prefix hasn't been rewritten or truncated during copy, and trims any unterminated final text line in the *private snapshot* (`trim_text_tail`) so active machine logs can be ingested safely without modifying source files.
- **Checkpointing (`_cwd_file_state`):** Tracks `(source_id, path_hash)` with `file_size`, `mtime_ns`, and `config_hash`. Files with incomplete rows or tail errors are retried (`ScanTracker`) without advancing the checkpoint.
- **Rotation & Paging:** `Scheduler.rotate()` and `max_files_per_cycle` prevent starvation when a directory has many files.

### B. MySQL Source Connector (`sql_source.py`)
- **Three Modes:**
  1. **Mapped Physical Table:** Explicit `columns` mapping; requires a single-column integer `PRIMARY KEY` as `cursor_column`.
  2. **Mapped View (`source_type: "view"`):** Supports `cursor_validation: "unique_integer"` (checks for NULLs and duplicates at boundary/checkpoint) or `"grouped_integer"` (for 1-to-many views like `selectedfaultview`, fetches complete equal-cursor groups up to `max_group_rows`, default 5000, max 20000).
  3. **Automatic All-Column Discovery ([`docs/AUTO_TABLES.md`](docs/AUTO_TABLES.md)):** Triggered when `columns` is omitted (e.g., `"tables": {"t_boards": "AOI_MAIN", "t_faults": "AOI_FAULTS"}`). Discovers schema and non-null integer PK/unique index (or composite integer key in `full_scan` mode) at runtime, mapping scalar columns to `LONGTEXT` and binary/blob/spatial columns to `LONGBLOB`.
- **Sync Modes:**
  - `incremental`: `WHERE cursor > last_id ORDER BY cursor LIMIT batch_size`, inserts with `ON DUPLICATE KEY UPDATE _cwd_hash = _cwd_hash` (no overwrites).
  - `full_scan`: Scans from `NULL` to end, wraps around to `NULL` on empty page, and updates existing rows on duplicate `_cwd_hash`.
- **Recovery Controls:** `read_timeout_seconds`, `missing_column_policy: "null"` (projects missing optional columns as SQL `NULL`), `log_progress` (throttled identical progress logs), and `replay_token` (triggers one-time replay when changed).

### C. HTTP API Connector (`api_source.py`)
- **Windowing:** Queries `[lo, hi]` bounded by `start_time`, `end_time`, `delay_seconds` (avoids live writes), `window_seconds`, and `overlap_seconds`. Advances `next_utc` in `_cwd_api_state` to `hi + 1s`.
- **Safety Guards:** Disables HTTP redirects (`NoRedirect`) and environment proxies (`ProxyHandler({})`), enforces `max_response_bytes` and `max_records`, validates `success_path`/`success_value`, `total_path`, `empty_response_keys`, and verifies every record's `event_time_field` falls within `[lo, hi]`.
- **Blank Required Fields:** `reject_blank_fields` (e.g., `personId` on FaceGate) counts blank observations as rejected and logs a `PENDING` entry in `_cwd_failed_records` without rolling back valid records in the same window.

---

## 6. Data Identity, Deduplication & SQL Reset Guard

- **Destination Table Layout (`MySQLStore.prepare`):**
  Every destination table has 5 internal metadata columns plus the mapped columns:
  `_cwd_hash` (`BINARY(32) PRIMARY KEY`), `_cwd_file`, `_cwd_sheet`, `_cwd_row`, `_cwd_imported_utc`.
- **Registry Protection (`_cwd_source_registry`):**
  Stores `(source_id, table_name, identity_hash, provisioning)`. If a source's identity contract (table, cursor, keys, mode, or URL) changes, or if a target table already exists unregistered, startup for that source is blocked rather than overwriting data.
- **Record Hashing (`row_hash`):**
  - `key_columns` present (including SQL PKs / composite keys): SHA-256 of `['key-v1', key_values]`.
  - `dedup_mode: "file_row"`: SHA-256 of `['file-row-v1', path_token, sheet, row_no]`.
  - Default `content` mode: SHA-256 of `['content-v1', record]`.
- **SQL Reset Guard (`sql_guard.py` -> `_cwd_sql_guard`):**
  Active for `incremental` SQL sources. Before paging, it runs two indexed reads in a `REPEATABLE READ` snapshot:
  1. Checks `MAX(cursor_column) >= saved high_id`.
  2. Checks the saved `high_id` anchor row still exists and its `anchor_fields` SHA-256 fingerprint matches.
  If the table is empty, max ID dropped, or the anchor vanished/changed, it persists a `RESET_BLOCKED` latch. Operators recover by inspecting the source and incrementing `reset_generation` by `1` (which salts future `_cwd_hash` values so reused IDs do not collide with historical rows).

---

## 7. Operational Accounting & Monitoring (`audit.py`, `Monitoring.sql`)

Every committed batch updates:
- `_cwd_machine_status`: Current state (`WAITING`, `ONLINE`, `NO_FILES`, `WARNING`, `OFFLINE`, `ERROR`, `RESET_BLOCKED`, `PAUSED`, `CONFIG_ERROR`), detail, attempt/success timestamps, files seen, and units processed.
- `_cwd_import_summary`: Per-unit (`file:...`, `sql:...`, `api:...`) reconciliation enforcing the invariant:
  `rows_seen == new_rows + known_rows + date_excluded + rejected_rows + ignored_rows` (rolls back on mismatch).
- `_cwd_failed_records`: Persistent `PENDING` / `RESOLVED` failure ledger with up to 20 sanitized row examples (auto-pruned 30 days after resolution).
- `_cwd_import_daily`: Daily UTC aggregate counters per `source_id`.

Operators can query all of these via [`scripts/Monitoring.sql`](scripts/Monitoring.sql).

---

## 8. Deployment, Health & Verification

- **Docker ([`Dockerfile`](Dockerfile), [`compose.yaml`](compose.yaml)):** Runs as non-root `10001:10001` with `read_only: true`, `cap_drop: [ALL]`, `/scratch` volume for worker snapshots, read-only bind mounts for `/config`, `/data`, and `/data/laser`, and `CWD_CONTAINER=1`.
- **Native Windows ([`Start.cmd`](Start.cmd)):** Bootstraps `.venv`, installs [`requirements.txt`](requirements.txt), runs `bootstrap.py` if `.env` is missing, and launches `importer.py`.
- **Healthcheck ([`healthcheck.py`](healthcheck.py)):**
  - Normal mode (`ok`): Checks supervisor heartbeat freshness (`<= 300s`) and destination DB/lock health.
  - `--strict`: Requires all configured sources to be `ONLINE` with zero `config_errors`.
  - `--details`: Outputs full JSON including `scheduler_phase` (`SYNC_WINDOW`, `DRAINING`, `COOLDOWN`, `QUEUED`, `WAITING`, `RUNNING`), remaining window/cool seconds, and worker counts.
- **Test Suite ([`docs/TEST_RESULTS.txt`](docs/TEST_RESULTS.txt), [`compose.test.yaml`](compose.test.yaml)):**
  Includes 19 test files in `tests/`. As recorded in `docs/TEST_RESULTS.txt`, 229 unit/mocked tests passed and 5 opt-in live-MySQL tests were skipped in the offline verification environment.
