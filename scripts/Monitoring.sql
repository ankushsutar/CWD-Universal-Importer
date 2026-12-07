USE mes;

-- 1. Last observed machine/table status; check age if importer is stopped or DB was offline.
SELECT machine_id, source_id, status, detail, files_seen, units_processed,
       last_attempt_utc, last_success_utc,
       TIMESTAMPDIFF(SECOND, updated_utc, UTC_TIMESTAMP()) AS status_age_seconds
FROM _cwd_machine_status ORDER BY machine_id, source_id;

-- 2. Latest file snapshot / SQL page. NULL means unknown/unread.
SELECT source_id, source_unit, status, rows_seen, new_rows, known_rows,
       date_excluded, rejected_rows, ignored_rows, count_complete, warning_count,
       rows_seen - (new_rows + known_rows + date_excluded + rejected_rows + ignored_rows) AS difference,
       checked_utc
FROM _cwd_import_summary ORDER BY checked_utc DESC LIMIT 200;

-- 3. Pending failure units; correct source or mapping, then importer retries automatically.
SELECT source_id, source_unit, reason, rejected_rows, row_examples, attempts,
       first_failed_utc, last_failed_utc
FROM _cwd_failed_records WHERE status='PENDING' ORDER BY last_failed_utc DESC;

-- 4. Daily committed scan counts (UTC ingestion day; repeated observations included).
SELECT * FROM _cwd_import_daily ORDER BY day_utc DESC, source_id LIMIT 200;

-- 5. Durable SQL generation/reset safety. No source table scan.
SELECT source_id, generation, high_id, blocked_reason, updated_utc
FROM _cwd_sql_guard ORDER BY source_id;

-- V9: API next unprocessed time, stored in UTC (convert to IST for display).
SELECT source_id, next_utc, DATE_ADD(next_utc, INTERVAL 330 MINUTE) AS next_ist,
       processed_at AS last_checkpoint_utc
FROM _cwd_api_state ORDER BY source_id;
