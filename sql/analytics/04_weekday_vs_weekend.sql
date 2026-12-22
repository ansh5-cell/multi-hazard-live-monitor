-- Are there more events on weekdays or weekends (average per day)?
-- Natural hazards should not care about the calendar. Wildfire detections
-- sometimes do, because people burn fields and debris more on some days.
SELECT
    t.hazard_type,
    CASE WHEN d.is_weekend THEN 'weekend' ELSE 'weekday' END AS day_type,
    count(*)                                     AS events,
    count(DISTINCT d.full_date)                  AS days_with_data,
    round(count(*)::NUMERIC / count(DISTINCT d.full_date), 1) AS events_per_day
FROM fact_hazard_events f
JOIN dim_date d        ON d.date_key = f.date_key
JOIN dim_hazard_type t ON t.hazard_type_key = f.hazard_type_key
WHERE NOT f.is_cancelled
GROUP BY t.hazard_type, d.is_weekend
ORDER BY t.hazard_type, day_type;
