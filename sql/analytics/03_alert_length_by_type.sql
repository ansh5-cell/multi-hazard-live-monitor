-- On average, how long does each kind of weather alert stay in effect?
-- alert_name is a "degenerate dimension": it lives right in the fact table.
SELECT
    f.alert_name,
    count(*)                              AS alerts,
    round(avg(f.duration_hours), 1)       AS avg_hours,
    round(max(f.duration_hours), 1)       AS longest_hours,
    round(avg(f.revision_count), 1)       AS avg_revisions
FROM fact_hazard_events f
WHERE f.alert_name IS NOT NULL
  AND f.duration_hours IS NOT NULL
GROUP BY f.alert_name
HAVING count(*) >= 3
ORDER BY alerts DESC
LIMIT 15;
