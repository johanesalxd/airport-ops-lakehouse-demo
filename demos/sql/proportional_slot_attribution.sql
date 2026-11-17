-- Proportional BigQuery Enterprise Slot Attribution by Statement Type and User
-- Demonstrates how autoscale reservation slot-hours attribute cleanly across ELT
-- workloads without double-counting multi-statement SCRIPT wrapper jobs.
--
-- Substituted placeholders:
--   ${PROJECT_ID}, ${REGION}, ${RESERVATION_ID}
-- Requires bigquery.jobs.listAll (or replace JOBS_BY_PROJECT with JOBS_BY_USER
-- for least-privilege tester self-inspection).

WITH scoped_jobs AS (
  SELECT
    job_id,
    user_email,
    statement_type,
    reservation_id,
    total_slot_ms,
    total_bytes_billed,
    TIMESTAMP_DIFF(end_time, start_time, MILLISECOND) AS duration_ms,
    creation_time
  FROM `${PROJECT_ID}.region-${REGION}.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
  WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
    AND state = 'DONE'
    AND error_result IS NULL
    -- Exclude parent SCRIPT wrapper jobs so child statements are not double-counted.
    AND statement_type IS DISTINCT FROM 'SCRIPT'
    AND (
      reservation_id = 'projects/${PROJECT_ID}/locations/${REGION}/reservations/${RESERVATION_ID}'
      OR ENDS_WITH(reservation_id, '/${RESERVATION_ID}')
      OR ENDS_WITH(reservation_id, '.${RESERVATION_ID}')
    )
),
aggregated AS (
  SELECT
    user_email,
    COALESCE(statement_type, 'UNKNOWN') AS statement_type,
    COUNT(*) AS job_count,
    SUM(COALESCE(total_slot_ms, 0)) AS sum_slot_ms,
    ROUND(SUM(COALESCE(total_slot_ms, 0)) / 3600000.0, 4) AS slot_hours,
    ROUND(SUM(COALESCE(total_bytes_billed, 0)) / POW(1024, 3), 4) AS gib_processed,
    MAX(creation_time) AS last_job_at
  FROM scoped_jobs
  GROUP BY user_email, statement_type
)
SELECT
  user_email,
  statement_type,
  job_count,
  slot_hours,
  ROUND(
    SAFE_DIVIDE(sum_slot_ms * 100.0, NULLIF(SUM(sum_slot_ms) OVER (), 0)),
    2
  ) AS pct_of_reservation_slots,
  gib_processed,
  last_job_at
FROM aggregated
ORDER BY sum_slot_ms DESC, job_count DESC;
