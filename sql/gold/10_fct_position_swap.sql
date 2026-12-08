-- Fact. Grain: (session_key, lap_number, gaining_driver, losing_driver).
-- Every swap of two cars between the end of the previous lap and the end of this lap
-- (both completed both laps; lap 1 is the start, see mart_race_outcome), with its cause:
--   pit:         the pass happened while one of the two cars was in the pit lane
--   neutralised: otherwise, the lap was under Safety Car, VSC or red flag
--   on_track:    a real overtake under green flag
--
-- On a lap where one of the two cars pits, the cause is decided by time, not by lap
-- (instructor feedback on the midterm): a car can be overtaken on track and only then
-- enter the pits in the same lap. The moment of the pass comes from the position feed
-- (silver_position: each driver's position with a timestamp, one row per change): the
-- first change of either car within the lap after which the gaining car is ahead. If it
-- lies inside a pit-lane visit of one of the two cars (entry = exit - lane duration, plus
-- 20 s on both sides for the feed's delay), the cause is pit. If the feed has no such
-- moment, the lap rule is kept: pit (cause_basis says which rule decided).
WITH swaps AS (
    SELECT
        a.session_key,
        a.race_date,
        a.lap_number,
        a.driver_number AS gaining_driver,
        b.driver_number AS losing_driver,
        a.is_pit_in_lap OR a.is_pit_out_lap OR b.is_pit_in_lap OR b.is_pit_out_lap
            AS on_pit_lap,
        a.is_neutralised OR b.is_neutralised AS is_neutralised
    FROM fct_lap_position AS a
    JOIN fct_lap_position AS a_prev
        ON a_prev.session_key = a.session_key
       AND a_prev.driver_number = a.driver_number
       AND a_prev.lap_number = a.lap_number - 1
    JOIN fct_lap_position AS b
        ON b.session_key = a.session_key
       AND b.lap_number = a.lap_number
       AND b.driver_number <> a.driver_number
    JOIN fct_lap_position AS b_prev
        ON b_prev.session_key = b.session_key
       AND b_prev.driver_number = b.driver_number
       AND b_prev.lap_number = b.lap_number - 1
    WHERE a.lap_number > 1
      AND a_prev.position > b_prev.position
      AND a.position < b.position
),
-- Search window of a pit-lap swap: from the earlier end of the two cars' previous laps
-- to the later end of their current laps.
pit_lap_window AS (
    SELECT
        s.session_key,
        s.lap_number,
        s.gaining_driver,
        s.losing_driver,
        least(la_prev.date_end, lb_prev.date_end) AS from_time,
        greatest(la.date_end, lb.date_end) AS to_time
    FROM swaps AS s
    JOIN fct_lap AS la
        ON la.session_key = s.session_key
       AND la.driver_number = s.gaining_driver
       AND la.lap_number = s.lap_number
    JOIN fct_lap AS la_prev
        ON la_prev.session_key = s.session_key
       AND la_prev.driver_number = s.gaining_driver
       AND la_prev.lap_number = s.lap_number - 1
    JOIN fct_lap AS lb
        ON lb.session_key = s.session_key
       AND lb.driver_number = s.losing_driver
       AND lb.lap_number = s.lap_number
    JOIN fct_lap AS lb_prev
        ON lb_prev.session_key = s.session_key
       AND lb_prev.driver_number = s.losing_driver
       AND lb_prev.lap_number = s.lap_number - 1
    WHERE s.on_pit_lap
),
-- Each driver's position as intervals [valid_from, valid_to).
feed AS (
    SELECT
        session_key,
        driver_number,
        position,
        date AS valid_from,
        lead(date) OVER (PARTITION BY session_key, driver_number ORDER BY date) AS valid_to
    FROM silver_position
),
-- Moments within the window when either car's position changed.
candidates AS (
    SELECT w.session_key, w.lap_number, w.gaining_driver, w.losing_driver, f.date AS t
    FROM pit_lap_window AS w
    JOIN silver_position AS f
        ON f.session_key = w.session_key
       AND f.driver_number IN (w.gaining_driver, w.losing_driver)
       AND f.date > w.from_time
       AND f.date <= w.to_time
),
-- The first of those moments at which the gaining car is ahead.
pass_moment AS (
    SELECT
        c.session_key,
        c.lap_number,
        c.gaining_driver,
        c.losing_driver,
        min(c.t) AS pass_time
    FROM candidates AS c
    JOIN feed AS fa
        ON fa.session_key = c.session_key
       AND fa.driver_number = c.gaining_driver
       AND fa.valid_from <= c.t
       AND (fa.valid_to > c.t OR fa.valid_to IS NULL)
    JOIN feed AS fb
        ON fb.session_key = c.session_key
       AND fb.driver_number = c.losing_driver
       AND fb.valid_from <= c.t
       AND (fb.valid_to > c.t OR fb.valid_to IS NULL)
    WHERE fa.position < fb.position
    GROUP BY c.session_key, c.lap_number, c.gaining_driver, c.losing_driver
),
-- Pit-lane visits (silver_pit.date is the pit exit), widened by 20 s for the feed's delay.
pit_lane AS (
    SELECT
        session_key,
        driver_number,
        date - make_dt_interval(0, 0, 0, CAST(coalesce(lane_duration_s, 0) AS DECIMAL(18, 6)))
            - INTERVAL 20 SECONDS AS from_time,
        date + INTERVAL 20 SECONDS AS to_time
    FROM silver_pit
),
pass_in_pit_lane AS (
    SELECT DISTINCT pm.session_key, pm.lap_number, pm.gaining_driver, pm.losing_driver
    FROM pass_moment AS pm
    JOIN pit_lane AS p
        ON p.session_key = pm.session_key
       AND p.driver_number IN (pm.gaining_driver, pm.losing_driver)
       AND pm.pass_time BETWEEN p.from_time AND p.to_time
)
SELECT
    s.session_key,
    s.race_date,
    s.lap_number,
    s.gaining_driver,
    s.losing_driver,
    CASE
        WHEN s.on_pit_lap AND (pm.pass_time IS NULL OR pl.lap_number IS NOT NULL) THEN 'pit'
        WHEN s.is_neutralised THEN 'neutralised'
        ELSE 'on_track'
    END AS cause,
    -- Which rule decided: the lap flags, the pass time, or the lap rule as a fallback.
    CASE
        WHEN NOT s.on_pit_lap THEN 'lap'
        WHEN pm.pass_time IS NULL THEN 'pit lap, no pass time'
        ELSE 'pass time'
    END AS cause_basis,
    pm.pass_time
FROM swaps AS s
LEFT JOIN pass_moment AS pm
    USING (session_key, lap_number, gaining_driver, losing_driver)
LEFT JOIN pass_in_pit_lane AS pl
    USING (session_key, lap_number, gaining_driver, losing_driver)
