-- 1. Accident counts by severity
SELECT s.severity_name, COUNT(*) AS accident_count
FROM fact_accident f
JOIN dim_severity s USING (severity_key)
GROUP BY s.severity_name
ORDER BY accident_count DESC;

-- 2. Monthly accident and casualty totals
SELECT d.year, d.month, COUNT(*) AS accidents, SUM(f.casualties) AS casualties
FROM fact_accident f
JOIN dim_date d USING (date_key)
GROUP BY d.year, d.month
ORDER BY d.year, d.month;

-- 3. Rank locations by accident count within each severity
WITH location_severity AS (
    SELECT l.location_name, s.severity_name, COUNT(*) AS accident_count
    FROM fact_accident f
    JOIN dim_location l USING (location_key)
    JOIN dim_severity s USING (severity_key)
    GROUP BY l.location_name, s.severity_name
)
SELECT *,
       DENSE_RANK() OVER (
           PARTITION BY severity_name ORDER BY accident_count DESC
       ) AS location_rank
FROM location_severity;

-- 4. Verify uniqueness / idempotency
SELECT accident_id, COUNT(*)
FROM fact_accident
GROUP BY accident_id
HAVING COUNT(*) > 1;

-- 5. Pipeline execution history
SELECT run_id, source_file, status, rows_read, rows_loaded, rows_rejected,
       started_at, finished_at
FROM etl_run_log
ORDER BY run_id DESC;
