-- Which part of the country has the most fire activity?
-- Rolling up from state to Census region is what dim_region's extra column is for.
SELECT
    r.census_region,
    count(*)                              AS detections,
    count(DISTINCT r.region_code)         AS states_with_fires,
    round(sum(f.fire_power_mw), 0)        AS total_fire_power_mw,
    round(avg(f.fire_power_mw), 1)        AS avg_fire_power_mw
FROM fact_hazard_events f
JOIN dim_region r      ON r.region_key = f.region_key
JOIN dim_hazard_type t ON t.hazard_type_key = f.hazard_type_key
WHERE t.hazard_type = 'wildfire'
GROUP BY r.census_region
ORDER BY detections DESC;
