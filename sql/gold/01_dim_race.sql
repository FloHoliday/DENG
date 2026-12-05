-- Dimension. Grain: one row per race (session_key).
-- The descriptive attributes of a race; every fact joins it by session_key.
-- total_laps = the leader's laps (the highest lap number anyone completed).
SELECT
    s.session_key,
    CAST(s.date_start AS DATE) AS race_date,
    s.meeting_key,
    s.season,
    s.circuit_short_name,
    s.meeting_name,
    s.country_name,
    s.date_start,
    s.date_end,
    l.total_laps
FROM silver_sessions AS s
LEFT JOIN (
    SELECT session_key, max(lap_number) AS total_laps
    FROM silver_laps
    GROUP BY session_key
) AS l USING (session_key)
WHERE s.is_race
