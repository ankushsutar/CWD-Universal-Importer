# V9.8 machine controls

## 1. Automatic source-to-destination table mapping

Inside the existing `Machine_config/AOI_ALL_TABLES.json`, the `tables` object now maps physical source table names (left) to central destination table names (right):

```json
"tables": {
  "t_boards": "AOI_MAIN",
  "t_faults": "AOI_FAULTS"
}
```

Column/key discovery remains automatic. For three machines with identical source tables, create three JSONs with distinct machine IDs, actual connection details and password environment variables, and distinct target names:

| Machine | Original source | Central destination |
|---|---|---|
| AOI 1 | t_boards / t_faults | AOI_MAIN / AOI_FAULTS |
| AOI 2 | t_boards / t_faults | AOI2_MAIN / AOI2_FAULTS |
| AOI 3 | t_boards / t_faults | AOI3_MAIN / AOI3_FAULTS |

Only AOI 1's known connection is configured; no invented machine addresses or demo data. A target belongs to exactly one source. A shared destination across machines is intentionally rejected because source keys may overlap.

Existing `"tables": ["t_boards", "t_faults"]` and array entries containing `source_table`, `table`, `id`, and `columns` still work. An array object without `columns` also uses automatic discovery; for custom per-table options, use that object form. Use an explicit unique `id` in object form when changing a registered destination. In dictionary shorthand, if source and destination names are equal, the old source ID is preserved. If different, the destination name becomes the suffix of the source ID. IDs must meet the existing 64-character combined ID limit; target names use the existing identifier validation.

Changing an existing target to a new name intentionally creates a new independent import and can replay source history into that table. No old table/checkpoint is renamed, deleted, or overwritten. Do not merge old and new copies without reconciliation. If the desired new target already exists or belongs to another registration, choose a fresh name or plan a controlled migration.

## 2. Window and cooldown

Add at the machine level (outside `tables`):

```json
"processing": {
  "window_seconds": 60,
  "cool_seconds": 300,
  "poll_seconds": 5,
  "batch_size": 500,
  "retry_seconds": 60,
  "warning_interval_seconds": 3600,
  "timeout_seconds": 300
}
```

Timing is in seconds. Valid window/cool values are integer 0–86400. A zero window disables timed scheduling and requires zero cool time. `window_seconds: 0, cool_seconds: 0` keeps ordinary cycle polling. A positive window and zero cooldown allow requeueing immediately. SQL table-level processing may override ordinary polling/batch/retry/timeout controls, but not the machine window/cool settings.

The supervisor has a pool of at most three actual worker processes (plus the supervisor and OS/Python helper processes). It grants at most three machine leases; each machine ID has one active unit at a time, even with several SQL tables. A machine that is queued does not start its window until admitted. Due tables within that machine rotate by earliest next-due time, so both boards and faults can make progress. `poll_seconds` remains a minimum interval between cycles, not a promise of exact frequency. A machine may reserve its lease while waiting for its next due table inside the window.

At window expiry, no new source cycle starts. Before starting a SQL page, API cycle, or individual file, the importer checks the deadline. A source operation already underway (including a complete SQL page/group, API response, or Excel/CSV file snapshot/transaction) may finish past the deadline; it commits or rolls back as a unit. This is a cooperative deadline, not a destructive hard cutoff. The 300-second cooldown begins after the final in-flight unit finishes. During cooldown no source cycle starts for that machine; other eligible machines get the freed worker. There is no separate unbounded RAM or disk backlog, so fetched data is processed directly into MySQL. Existing hard worker timeout still protects against hanging operations. A hard timeout, process crash, shutdown, or explicit configuration replacement may roll back an unfinished transaction; its checkpoint remains retryable.

A restart resets the in-memory scheduling windows and cooldowns; database checkpoints and imported data remain durable. Hot JSON reload is retained. Editing/removing an active configuration may stop that affected worker as in V9.7; change timings during cooldown if an uninterrupted current batch is required. Scheduling applies to logical machine IDs; if two JSON files point at the same physical host with different IDs, they have separate windows. The old AOI view config remains enabled for compatibility; disable it if only the new all-column physical-table imports are required.

`api.window_seconds` is still the historical time range of an API request, not the scheduler fetch window. Use `processing.window_seconds` for the scheduling control. FaceGate remains in ordinary polling mode by default.

## 3. Monitor

```powershell
docker compose exec importer python healthcheck.py --details
```

The health JSON contains `max_workers`, `worker_processes`, `active_workers`, `active_machines`, and per-source `scheduler_phase` (`SYNC_WINDOW`, `DRAINING`, `COOLDOWN`, `QUEUED`, `WAITING`, `RUNNING`), `window_remaining_seconds` and `cool_remaining_seconds`. Existing MySQL status and reconciliation tables retain their data-processing meanings. A planned cooldown alone is not a failed machine. Strict health can still be degraded for a source that has not successfully processed or has an actual error.

## 4. Performance and security

A 60-second window plus 300-second cooldown provides at most about one-sixth of wall time for source fetching before queue waits and drain time. For high-volume machines, measure backlog, batch time and network/database usage and increase the window or shorten the cooldown as needed. Composite-key full_scan still revisits records and uses complete leading-key groups, with the existing group cap. Automatic all-column mode still requires supported non-null integer keys, and copies scalar values to LONGTEXT and binary values to LONGBLOB, not exact original DDL. No source tables are modified. This ZIP includes the existing private `.env`; keep it secure and prefer restricted accounts in production. Live MySQL, real AOI, Docker and Windows tests are required before unattended production.
