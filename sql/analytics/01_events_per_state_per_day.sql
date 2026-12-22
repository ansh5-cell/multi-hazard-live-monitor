-- How many events of each type happened in each state, per day (last 7 days)?
-- A classic star-schema query: the fact table joined to three dimensions,
-- then grouped by dimension columns.
SELECT
    d.full_date,
    r.region_code,
    t.hazard_type,
    count(*) AS events
FROM fact_hazard_events f
JOIN dim_date d        ON d.date_key = f.date_key
JOIN dim_region r      ON r.region_key = f.region_key
JOIN dim_hazard_type t ON t.hazard_type_key = f.hazard_type_key
WHERE d.full_date >= current_date - 7
  AND r.region_type IN ('state', 'district', 'territory')
  AND NOT f.is_cancelled
GROUP BY d.full_date, r.region_code, t.hazard_type
ORDER BY d.full_date DESC, events DESC
LIMIT 30;
