-- BigQuery Standard SQL. Run after historical loading and dbt build.
-- Review bytes processed before execution. Counts outside backfill may exist.
DECLARE start_day DATE DEFAULT DATE '2022-01-01';
DECLARE end_day DATE DEFAULT DATE '2026-12-28';

-- 1. Monthly Silver coverage and primary key integrity.
WITH records AS (
 SELECT 'crashes' AS source, crash_date, CAST(collision_id AS STRING) AS pk, source_updated_at FROM `nyc-road-safety-data-platform.nyc_accidents_silver.crashes`
 UNION ALL
 SELECT 'vehicles', crash_date, CAST(unique_id AS STRING), source_updated_at FROM `nyc-road-safety-data-platform.nyc_accidents_silver.vehicles`
 UNION ALL
 SELECT 'person', crash_date, CAST(unique_id AS STRING), source_updated_at FROM `nyc-road-safety-data-platform.nyc_accidents_silver.person`
), months AS (
 SELECT month, source FROM UNNEST(GENERATE_DATE_ARRAY(DATE_TRUNC(start_day, MONTH), DATE_TRUNC(end_day, MONTH), INTERVAL 1 MONTH)) month
 CROSS JOIN UNNEST(['crashes','vehicles','person']) source
), counts AS (
 SELECT source, DATE_TRUNC(crash_date, MONTH) month, COUNT(*) AS rows_count,
 COUNT(DISTINCT pk) AS distinct_keys, COUNTIF(pk IS NULL OR TRIM(pk)='') AS invalid_keys,
 COUNTIF(source_updated_at IS NULL) AS missing_update
 FROM records WHERE crash_date BETWEEN start_day AND end_day GROUP BY 1,2
)
SELECT m.*, COALESCE(c.rows_count,0) AS rows_count, c.distinct_keys, c.invalid_keys, c.missing_update
FROM months m LEFT JOIN counts c USING(source,month) ORDER BY month,source;

-- 2. Global duplicate keys (including records outside backfill).
SELECT 'crashes' AS source, COUNT(*) AS rows_count, COUNT(DISTINCT collision_id) AS unique_keys FROM `nyc-road-safety-data-platform.nyc_accidents_silver.crashes`
UNION ALL SELECT 'vehicles', COUNT(*), COUNT(DISTINCT unique_id) FROM `nyc-road-safety-data-platform.nyc_accidents_silver.vehicles`
UNION ALL SELECT 'person', COUNT(*), COUNT(DISTINCT unique_id) FROM `nyc-road-safety-data-platform.nyc_accidents_silver.person`;

-- 3. Silver vs Gold row counts: differences should be zero.
SELECT 'crashes' AS source,
 (SELECT COUNT(*) FROM `nyc-road-safety-data-platform.nyc_accidents_silver.crashes`) -
 (SELECT COUNT(*) FROM `nyc-road-safety-data-platform.nyc_accidents_gold.fct_crashes`) AS difference
UNION ALL SELECT 'vehicles',
 (SELECT COUNT(*) FROM `nyc-road-safety-data-platform.nyc_accidents_silver.vehicles`) -
 (SELECT COUNT(*) FROM `nyc-road-safety-data-platform.nyc_accidents_gold.fct_vehicles`)
UNION ALL SELECT 'person',
 (SELECT COUNT(*) FROM `nyc-road-safety-data-platform.nyc_accidents_silver.person`) -
 (SELECT COUNT(*) FROM `nyc-road-safety-data-platform.nyc_accidents_gold.fct_person`);

-- 4. Crash KPIs and child coverage. Missing child data is not zero.
SELECT EXTRACT(YEAR FROM crash_date) AS year, COUNT(*) AS crashes,
 SUM(persons_injured) AS injured, SUM(persons_killed) AS killed,
 COUNTIF(persons_killed > 0) AS fatal_crashes,
 COUNTIF(NOT has_vehicle_data) AS missing_vehicle_data,
 COUNTIF(NOT has_person_data) AS missing_person_data,
 COUNTIF(has_person_data AND persons_injured IS DISTINCT FROM injured_person_count) AS injury_mismatches,
 COUNTIF(has_person_data AND persons_killed IS DISTINCT FROM killed_person_count) AS fatality_mismatches
FROM `nyc-road-safety-data-platform.nyc_accidents_gold.fct_crashes`
WHERE crash_date BETWEEN start_day AND end_day GROUP BY 1 ORDER BY 1;

-- 5. Recent warehouse query costs; requires permission to view project jobs.
SELECT DATE(creation_time) AS day, COUNT(*) AS jobs,
 ROUND(SUM(total_bytes_processed)/POW(1024,3),3) AS gib_processed,
 ROUND(SUM(total_bytes_billed)/POW(1024,3),3) AS gib_billed
FROM `nyc-road-safety-data-platform.region-europe-central2.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
 AND job_type='QUERY' AND state='DONE' AND error_result IS NULL
 AND (statement_type IS NULL OR statement_type != 'SCRIPT')
GROUP BY 1 ORDER BY 1;

-- Also reconcile each monthly source count against Socrata API and successful
-- ingestion manifests, check quarantine and all loading manifests, and run dbt build.
-- Source counts can change over time; overlapping incremental batches are not additive.
