-- Dimension. Grain: one row per driver in one race (session_key, driver_number).
-- Per race and not per person: drivers can change teams during a season (and a driver
-- number is not guaranteed to stay with one person), and OpenF1 delivers the drivers per
-- session. So a race always shows the team the driver actually drove for, without
-- keeping history rows (no slowly changing dimension needed).
-- race_date: the race's day, the partition column in BigQuery (like every gold table).
SELECT d.session_key, r.race_date, d.driver_number, d.name_acronym, d.full_name, d.team_name
FROM silver_drivers AS d
JOIN dim_race AS r USING (session_key)
