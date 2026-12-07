# V9.8 update: custom destination mapping

Use `"tables": {"t_boards": "AOI_MAIN", "t_faults": "AOI_FAULTS"}` for automatic column and key discovery with explicit destination names. This is already configured in AOI_ALL_TABLES.json. The old list shorthand and object-style mappings described below still work. Mapping to a different destination creates a new source identity by default; old tables and checkpoints remain untouched. Use a different destination table for every machine. See MACHINE_WINDOWS.md for details.

The following sections describe the retained V9.7 automatic-copy logic and its original example; the current bundled destination names are AOI_MAIN and AOI_FAULTS.

# V9.7 — automatic all-column MySQL import with composite integer keys (V9.6 base)

Existing mapped SQL, file, and API configurations continue unchanged. Automatic mode is opt-in: omit `columns`, or put a physical table name directly in the `tables` array. The source account needs SELECT and sufficient metadata visibility. No source writes.

## AOI example (already included in Machine_config/AOI_ALL_TABLES.json)

The two candidates from the machine's SHOW TABLES list are `t_boards` and `t_faults`. The user supplied t_faults DDL confirming PRIMARY KEY (DBBoardID, SubBoardID, ComponentID). t_boards key is discovered at runtime. The configuration is enabled in V9.7. Existing AOI view configuration remains untouched; if replacing the views, disable the old AOI.json at the top-level to avoid redundant reads. Old destination tables and records remain. Do not merge the old and new copies without reconciliation.

```json
{
  "id": "AOI-ALL",
  "type": "mysql",
  "enabled": true,
  "connection": {
    "host": "10.0.1.205",
    "port": 3306,
    "database": "aoidatav4",
    "user": "sa",
    "password_env": "AOI_01_PASSWORD"
  },
  "tables": ["t_boards", "t_faults"]
}
```

The automatic importer copies all discovered columns, automatically creates destination tables `t_boards` and `t_faults`, and uses the same read-only paging, deduplication, audit and transaction/checkpoint logic. Source column names are preserved, including spaces; names beginning `_cwd_` are reserved for internal metadata. Existing unregistered destination tables are never taken over. Use a different destination name (object form below) if needed.

The mode detects a non-null single-column integer primary key, or falls back to a non-null single-column integer unique index. If no single integer key exists, V9.7 discovers a non-null all-integer composite PRIMARY or UNIQUE index, using its first column for complete-group paging and every key column for deduplication. Composite mode requires full_scan. Text-only keys, mixed/non-integer composite keys and keyless tables are still rejected rather than inventing an unreliable cursor. Views still use the existing explicit mapping modes. For any rejected table, use `SHOW COLUMNS FROM table_name` and `SHOW INDEX FROM table_name` on the source to identify an appropriate strategy. A repeated DBBoardID does not matter if the physical fault table has a different suitable unique key.

Destination columns use LONGTEXT for scalar/text values (as in the existing importer) and LONGBLOB for binary/blob/bit/spatial values. This copies the column names and values, not an exact physical DDL replica: original data types, constraints, indexes, defaults, triggers, and foreign keys are not cloned. Special spatial binary representations, very large BLOBs, and old server encodings require live validation. Added columns are detected and added automatically; dropped source columns are not deleted from destination. A text/binary storage-class conflict is blocked. The default full_scan revisits existing IDs and updates values; source deletes are not propagated. If a source reuses IDs in full_scan, the existing ID is updated (not versioned automatically).

## Optional table-level controls

```json
{
  "source_table": "t_boards",
  "id": "boards",
  "table": "AOI_01_Boards_All",
  "sync_mode": "incremental",
  "batch_size": 500,
  "date_filter": {"enabled": false}
}
```

Default full_scan is safest for revisiting mutable source records, but scanning millions of rows is expensive. Use incremental for strictly increasing append-only IDs, keeping the existing reset guard. Incremental does not revisit old records to populate new columns or catch updates. Switching mode changes the identity contract; choose a fresh source ID and destination or plan a controlled migration. An optional `cursor_column` may select one of the verified unique integer indexes. Date filter is optional and refers to an original column name; no date filter by default. Auto mode does not push dates down into the source query.

## Start

Stop V9.6 in its project folder, back up central database, extract V9.7, retain your current .env and customized configs (plus new auto configuration), then `docker compose up -d --build`. Windows alternative: `.\Start.cmd`. One deployment only. JSON changes reload automatically.

Verify `SHOW TABLES FROM erp_machine_data;` and `SELECT * FROM erp_machine_data._cwd_machine_status WHERE source_id LIKE 'AOI-ALL.%';`. Use `SELECT * FROM erp_machine_data.t_boards LIMIT 20;` and `SELECT * FROM erp_machine_data.t_faults LIMIT 20;` once provisioned. Run large counts during low production.

Security: the existing .env includes credentials; keep ZIP private. Test on the real machine and with realistic data volumes before factory-wide deployment.

## Composite key controls
For t_faults, the destination hash is derived from DBBoardID + SubBoardID + ComponentID. Each complete leading-key group is fetched in a consistent snapshot; batches never checkpoint halfway through a group. The default max_group_rows is 5000, configurable up to 20000 (object form). If a group exceeds the limit, that page is blocked and the checkpoint remains unchanged. Composite full_scan revisits keys and updates changed non-key fields. Source deletions are not propagated. Reused identical composite keys after a source reset update existing rows unless a new reset_generation is explicitly approved; automatic reset detection remains incremental-only. Source changes between pages are eventually revisited, not a single atomic whole-table replica. No source tables are changed.
