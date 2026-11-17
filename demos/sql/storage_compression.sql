-- BigQuery Storage Compression & Physical vs Logical Footprint Analysis
-- Compares logical uncompressed bytes against active physical, time-travel, and
-- fail-safe Capacitor bytes across bronze/silver/gold/control datasets.
--
-- Substituted placeholders:
--   ${PROJECT_ID}, ${REGION}, ${DS_BRONZE}, ${DS_SILVER}, ${DS_GOLD}, ${DS_CONTROL}
-- Privilege & visibility note:
--   Project-scoped `region-${REGION}.INFORMATION_SCHEMA.TABLE_STORAGE` only includes
--   datasets for which the caller holds `bigquery.tables.get` / metadata visibility
--   (enable_info_schema_storage: grant dataViewer or metadataViewer on target datasets;
--   organization-wide reporting uses `INFORMATION_SCHEMA.TABLE_STORAGE_BY_ORGANIZATION`).

SELECT
  table_schema AS dataset_name,
  table_name,
  table_type,
  storage_billing_model,
  total_rows,
  ROUND(total_logical_bytes / POW(1024, 3), 6) AS total_logical_gib,
  ROUND(active_logical_bytes / POW(1024, 3), 6) AS active_logical_gib,
  ROUND(long_term_logical_bytes / POW(1024, 3), 6) AS long_term_logical_gib,
  ROUND(total_physical_bytes / POW(1024, 3), 6) AS total_physical_gib,
  ROUND(active_physical_bytes / POW(1024, 3), 6) AS active_physical_gib,
  ROUND(time_travel_physical_bytes / POW(1024, 3), 6) AS time_travel_physical_gib,
  ROUND(fail_safe_physical_bytes / POW(1024, 3), 6) AS fail_safe_physical_gib,
  ROUND(
    SAFE_DIVIDE(active_logical_bytes, NULLIF(active_physical_bytes, 0)),
    2
  ) AS active_compression_ratio,
  ROUND(
    SAFE_DIVIDE(total_logical_bytes - total_physical_bytes, NULLIF(total_logical_bytes, 0)) * 100.0,
    2
  ) AS net_physical_savings_pct
FROM `${PROJECT_ID}.region-${REGION}.INFORMATION_SCHEMA.TABLE_STORAGE`
WHERE deleted = FALSE
  AND table_schema IN (
    '${DS_BRONZE}',
    '${DS_SILVER}',
    '${DS_GOLD}',
    '${DS_CONTROL}'
  )
  AND total_logical_bytes > 0
ORDER BY total_logical_bytes DESC, dataset_name, table_name;
