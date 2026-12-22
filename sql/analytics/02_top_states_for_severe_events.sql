-- Which 10 states had the most severe events (severity 4 or 5) in the last 7 days?
SELECT
    r.region_name,
    count(*) FILTER (WHERE t.hazard_type = 'earthquake')    AS earthquakes,
    count(*) FILTER (WHERE t.hazard_type = 'weather_alert') AS weather_alerts,
    count(*) FILTER (WHERE t.hazard_type = 'wildfire')      AS wildfires,
    count(*)                                                AS total_severe
FROM fact_hazard_events f
JOIN dim_date d        ON d.date_key = f.date_key
JOIN dim_region r      ON r.region_key = f.region_key
JOIN dim_hazard_type t ON t.hazard_type_key = f.hazard_type_key
WHERE f.severity >= 4
  AND d.full_date >= current_date - 7
  AND r.region_type IN ('state', 'district', 'territory')
  AND NOT f.is_cancelled
GROUP BY r.region_name
ORDER BY total_severe DESC
LIMIT 10;
