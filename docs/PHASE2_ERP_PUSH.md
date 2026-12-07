# Phase 2: ERP / MES REST API Pusher Architecture

## 1. Overview

Phase 1 (**Importer**) collects data from factory machines (Files, MySQL, HTTP APIs) into the central MySQL database (`erp_machine_data` / `mes`).
Phase 2 (**ERP Pusher**) reads newly committed records from those central MySQL tables and pushes them in ordered JSON batches to the **ERP / MES REST API**.

### Key Design Goals
- **Decoupled from machine ingestion:** An ERP server outage or slow response never blocks or slows down factory machine data collection.
- **Exact, lossless checkpointing:** Uses keyset pagination on `(_cwd_imported_utc, _cwd_hash)` — no modifications to existing machine table schemas are required.
- **At-least-once delivery with idempotent payload keys:** Sends `_cwd_hash` (hex) as a deterministic `record_id` alongside mapped fields so the ERP MES endpoint can deduplicate retries safely.
- **Fail-closed & credential-safe:** Auth tokens/headers are loaded from `.env` via `headers_env`; TLS verification is enabled by default for HTTPS; unsuccessful HTTP/JSON responses do not advance checkpoints.
- **Hot-reloadable:** `ERP_config/*.json` is monitored alongside `Machine_config/*.json`.

---

## 2. Architecture Flow

```text
Central MySQL (Machine Tables)
  │  SELECT _cwd_hash, _cwd_imported_utc, ...
  │  WHERE (_cwd_imported_utc > last_utc)
  │     OR (_cwd_imported_utc = last_utc AND _cwd_hash > last_hash)
  │  ORDER BY _cwd_imported_utc ASC, _cwd_hash ASC
  │  LIMIT batch_size
  ▼
cwd_importer/erp_push.py (Pusher Engine)
  │  Builds JSON payload: { "target_id": ..., "table": ..., "records": [...] }
  │  POST / PUT / PATCH -> ERP MES REST API (urllib, TLS, headers_env)
  ▼
On 2xx + valid success_path/success_value:
  │  Atomically updates _cwd_erp_state (last_imported_utc, last_hash, pushed_rows)
  │  Updates _cwd_erp_status (ONLINE / OFFLINE / ERROR / PAUSED / WAITING)
```

---

## 3. Configuration (`ERP_config/*.json`)

Each JSON file in `ERP_config/` defines one push target (disabled by default until configured):

```json
{
  "id": "ERP-AOI-MAIN",
  "enabled": false,
  "source_table": "AOI_MAIN",
  "columns": {
    "DBBoardID": "board_id",
    "BoardName": "board_name",
    "TestTime": "test_time"
  },
  "api": {
    "url": "https://erp-mes.example.com/api/v1/machine-data/aoi",
    "method": "POST",
    "headers_env": {
      "Authorization": "ERP_API_TOKEN"
    },
    "records_key": "records",
    "include_metadata": true,
    "success_path": "status",
    "success_value": "ok",
    "timeout_seconds": 30
  },
  "processing": {
    "poll_seconds": 10,
    "retry_seconds": 60,
    "batch_size": 200
  }
}
```

### Configuration Notes
- `api.delivery_mode`:
  - `"batch"` (default): Sends `{"target_id": ..., "source_table": ..., "records": [...]}` in one HTTP request.
  - `"single_event"`: Sends one JSON object per row (built from `event_template` + dotted `columns` mappings, e.g. `"work_context.board_serial"`) to endpoints such as Frappe's `cwd_mes.api.ingest_machine_event`, advancing `_cwd_erp_state` after each accepted event.
- `api.success_path` / `api.success_values`: Supports multiple accepted statuses (for example `"message.status"` in `["success", "duplicate_ignored"]` for `cwd_mes` idempotent retries).
- `api.derive_production`: When `true`, inspects `quality.result` against `api.pass_values` (default `["PASS", "OK", "0"]`) and automatically populates `production.delta_good_count` / `production.delta_reject_count`.
- `columns`: Maps central MySQL column names to ERP JSON field names (supports dotted paths in `single_event` mode). Set `"columns": "*"` to forward all non-`_cwd_*` columns as-is.
- `api.include_metadata`: When `true` (default), includes `_cwd_record_id` (hex `_cwd_hash`), `_cwd_source_file`, and `_cwd_imported_utc`. In `single_event` mode, `event_id` is automatically derived as a deterministic UUID from `_cwd_hash` if not explicitly mapped.
- `api.headers_env`: Maps HTTP header names to `.env` environment variable names (e.g. `Authorization: token <api_key>:<api_secret>`). Requires `https://` unless `allow_insecure_auth: true` is explicitly set (for internal LAN HTTP).

---

## 4. Control Tables in Central MySQL

- `_cwd_erp_state`: Stores `(target_id, last_imported_utc, last_hash, config_hash, pushed_rows, updated_utc)`.
- `_cwd_erp_status`: Stores `(target_id, config_file, status, detail, last_attempt_utc, last_success_utc, updated_utc, pushed_total)`.
