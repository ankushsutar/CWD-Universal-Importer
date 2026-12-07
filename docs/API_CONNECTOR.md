# V9.1 FaceGate compatibility update

FaceGate returns `{"code":0,"msg":"查询成功"}` for a successful empty query. The optional `api.empty_response_keys` setting permits a missing **top-level** records path only after the configured success status passes and only when every top-level key is in the explicit allowlist. Unexpected keys, non-array `data`, non-success codes and malformed JSON still fail closed.

Add these two properties inside the existing `api` object (not at the root):

```json
"empty_response_keys": ["code", "msg"],
"reject_blank_fields": ["personId"]
```

The optional `reject_blank_fields` setting only permits present-but-empty/null/whitespace values for specified required source fields (not the event timestamp). Such observations are counted as rejected, and a persistent window-specific PENDING failure is recorded in `_cwd_failed_records` with up to 20 row/time references. Valid punches, the failure ledger, reconciliation and checkpoint commit atomically. Other missing/invalid required fields, invalid timestamps and database failures still roll back the window. Blank IDs cannot be assigned to employees; the ledger does not retain full raw payloads. Reconciliation counts observations, so overlaps may observe an unidentified punch again. A successful re-query of exactly the same window with no such rejections resolves that window ledger entry; changing the time-window boundaries may require manual review. To recover corrected historical punches, set the start/end time to replay the affected period; existing valid record identities stay unchanged. Changing these API settings invalidates the API config fingerprint and may replay the configured start time. This is safe for previously committed identities but can take time.

Upgrade in place: replace `api_source.py`, add the two keys above to your existing FaceGate JSON, retain `.env` and all other machine configurations, then run `docker compose up -d --build importer`. For Windows stop the old process before replacing files and run `./Start.cmd` (PowerShell: `.\Start.cmd`). The bundled full ZIP retains the original disabled FaceGate template; enable it only on the intended host. No new dependencies or database tables.

# V9 HTTP API machine connector

V8 file and MySQL paths retain their existing behavior. V9 adds `type: "api"` to Machine_config and a new InnoDB table `_cwd_api_state`. The supervisor creates it automatically, and each API source has its own existing supervised worker. No additional Python package is needed.

## Enable the FaceGate machine

1. Stop V8 in the old folder, back up `mes` (including all `_cwd_*` tables), and extract V9. Copy customized machine configurations and extra source passwords. The supplied `.env` retains the requested destination root/root and database mes. Keep it private; use a dedicated account for production.
2. From the machine or Docker host, test a small time range (use real dates known to contain data):

```powershell
curl.exe --noproxy "*" -sS -X POST "http://10.0.3.224:9901/apiExt/FindRecords" -d "personId=-1" --data-urlencode "startTime=2026-11-24 00:00:00" --data-urlencode "endTime=2026-11-24 00:04:59"
```

3. Open `Machine_config/FACEGATE_API.json`. The supplied response envelope assumes `{"code":0,"data":[...]}`. **This is an unverified assumption, not a confirmed device specification.** Match `records_path` and `success_path`/`success_value` to the actual response. A root array uses `records_path: ""`; nested arrays use e.g. `data.records`. Remove success_path and success_value only for an API with no application-level status indicator. If the endpoint returns a JSON-encoded string instead of an array, the connector rejects it; it does not automatically double-decode.
4. Set `api.start_time` to the first desired event time in `api.timezone`. Set `api.end_time` to a fixed inclusive end or null for continuous operation. Set `enabled` to true and save. The example is disabled by default to prevent accidental attendance imports. No restart is required for JSON edits.
5. Start with `docker compose up -d --build` or `./Start.cmd` in Windows PowerShell (`.\Start.cmd`). Do not run both. Docker still requires the existing C:/Data MES bind to exist; edit the compose mount if deploying an API-only instance without this folder. The LAN device must be reachable from the runtime; no new inbound port or volume is needed for the API connector.

## Configuration

- `method`: POST or GET. POST `encoding`: form or json. GET uses URL-encoded query parameters.
- `params`: static request parameters, e.g. `personId: "-1"`; configure types as required by the API. Do not store credentials here.
- `start_param`/`end_param`: actual API parameter names. `time_format`: strftime format for both, default `%Y-%m-%d %H:%M:%S`.
- `start_time` / `end_time`: local timestamps (or explicit ISO offsets); whole seconds only. Query timezone defaults to Asia/Kolkata. Internal checkpoints are UTC. The implementation assumes both API query endpoints are inclusive at second resolution.
- `event_time_field`: required mapped destination timestamp, validated against the requested interval. `event_time_format`: optional response timestamp format. Default parses ISO and supported 12-hour/day-first formats. Retains original source value in MySQL.
- `window_seconds`: new time covered each successful request; default 300. `overlap_seconds`: re-query previous seconds, default 30. `delay_seconds`: avoid the most recent 5 seconds while device is still writing. `timeout_seconds`: HTTP socket timeout; worker timeout is separately controlled in processing.
- `max_records`: fail closed when response reaches this count; set to the **actual known device limit**. `max_response_bytes`: limit response memory. `total_path`: optional response count field; when supplied, mismatching count causes rollback/retry. Reduce window if limits are hit. Pagination is not implemented; devices that paginate or silently truncate need additional adaptation before production use.
- `headers_env`: optional HTTP headers mapped to `.env` variable names, e.g. `{"Authorization":"API_TOKEN"}`. HTTPS is required by default for authentication headers. TLS certificate validation stays enabled. No redirects or environment proxy forwarding.
- `columns`: source JSON field paths to destination columns. Missing optional fields become SQL NULL; required fields must exist and be nonblank. All records must be objects. Nested fields use dot paths.
- `key_columns`: stable event key. The FaceGate example uses employee_id + punch_time + direction because deviceKey can be empty. **Verify uniqueness across devices**; same employee/direction/second on two devices may collapse. Prefer a real event ID if available. Timestamp text representation must be stable for the configured key. Changing identity requires a new ID/table or a controlled migration. Optional fields of existing API records are not updated. API source never deletes historical records.
- `date_filter`: optional V8 row-level date policy; may be disabled. The query time window is independent and still requires an event timestamp. Changing API bounds, date policy, field mapping or API options causes a replay from configured start_time, with existing identities protected. Changing identity-bearing fields (URL, method, static params, response records path or key mapping) is blocked by the existing registry for safety.

## Failure handling and coverage

Each successful response commits rows, reconciliation and next timestamp in one transaction. A malformed row, unknown response envelope, incorrect status, timestamp outside window, limit breach, or database error prevents checkpoint advancement. Pending failures appear in `_cwd_failed_records`, health in `_cwd_machine_status`, and the latest reconciliation in `_cwd_import_summary`. Network outages use the inherited warning interval and retry scheduling. Fix a source/configuration issue and the same window is retried. No raw rejected payload is persisted. Records arriving later than the overlap interval can be missed; configure overlap and/or deliberately replay by changing start_time or another replay-triggering setting. For a fixed end_time there is no automatic final-window replay after completion; verify counts and replay if needed. Do not treat an empty result or a successful HTTP response alone as proof of complete source data.

Health command: `docker compose exec importer python healthcheck.py --details`. `Monitoring.sql` includes the UTC API checkpoint and IST display. The API template assumes a single endpoint per source, one complete response per window, a read-only log query, stable keys and clock, and JSON responses. Do not configure state-changing HTTP APIs. No real FaceGate, Windows, Docker, or MySQL server was available in this test environment; the included local HTTP server tests and mocked transaction tests do not replace acceptance testing. Run a small verified range first, compare exact event keys with the source, then test outage/restart and expand.
