-- What share of each hazard type ends up in a multi-hazard cluster,
-- and are clustered events more severe than the rest?
SELECT
    t.hazard_type,
    count(*)                                                  AS events,
    count(*) FILTER (WHERE f.in_cluster)                      AS in_a_cluster,
    round(100.0 * count(*) FILTER (WHERE f.in_cluster) / count(*), 1) AS percent_clustered,
    round(avg(f.severity) FILTER (WHERE f.in_cluster), 2)     AS avg_severity_clustered,
    round(avg(f.severity) FILTER (WHERE NOT f.in_cluster), 2) AS avg_severity_other
FROM fact_hazard_events f
JOIN dim_hazard_type t ON t.hazard_type_key = f.hazard_type_key
WHERE NOT f.is_cancelled
GROUP BY t.hazard_type
ORDER BY t.hazard_type;
