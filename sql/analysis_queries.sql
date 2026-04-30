/*

Related files:
  - scripts/ingest.py          builds `data/nyc_yellow.db`
  - notebooks/analysis.ipynb   can load these with `pd.read_sql(...)`


Data limitation (tips)
----------------------
Yellow Taxi `tip_amount` under-represents cash tips (TLC: card tips are
recorded in the data; cash tips often are not). Interpret tip comparisons by
`payment_type` with that in mind.

How to run these queries (workflow pseudocode)
-----------------------------------------------
    BEGIN
      OPEN data/nyc_yellow.db (sqlite3 CLI, DB Browser, or Python sqlite3/pandas)

      FOR each SELECT block below:
          RUN the statement
          STORE the result set (e.g. DataFrame in the notebook)

      OPTIONAL: run EXPLAIN QUERY PLAN on heavy SELECTs to inspect index use
    END

Schema contract (must match ingest.py)
--------------------------------------
Table `taxi_zones` (dimension / lookup):
  - location_id   INTEGER   (joins to trips.pu_location_id / do_location_id)
  - borough       TEXT
  - zone          TEXT
  - service_zone  TEXT

Table `trips` (fact table — already cleaned in Python, but SQL can still filter):
  - tpep_pickup_datetime   TEXT  ('YYYY-MM-DD HH:MM:%S' from ingest.py)
  - tpep_dropoff_datetime  TEXT
  - trip_duration_seconds  REAL
  - pu_location_id, do_location_id  INTEGER
  - fare_amount, tip_amount, total_amount, trip_distance  REAL
  - payment_type, ratecode_id, passenger_count, ...

SQLite datetime note
--------------------
`strftime` works on our pickup/dropoff TEXT because the format is lexicographically
sortable and matches SQLite’s expected patterns for `%Y-%m-%d %H:%M:%S`.

TLC `payment_type` quick reference (Yellow)
-------------------------------------------
  1 = Credit card
  2 = Cash
  3 = No charge
  4 = Dispute
  5 = Unknown
  6 = Voided trip
(Exact semantics: TLC data dictionary — treat rare codes as “other / investigate”.)

How to run ad hoc (terminal)
----------------------------
    sqlite3 data/nyc_yellow.db

    .read sql/analysis_queries.sql

To get back out of the SQLite session when you're done, type .quit

Or copy a single SELECT into the sqlite3 shell / DB Browser for SQLite.
*/


-- =============================================================================
-- QUERY 1 — Hourly demand & average economics
-- =============================================================================
--
-- Business question:
--   “At what time of day do we see the most trips, and how do average fare
--    and total charged move across the day?”
--
-- SQL techniques:
--   - FILTERING: none beyond ingest cleaning (add WHERE here if you tighten scope)
--   - GROUP BY: hour-of-day bucket
--   - AGGREGATION: COUNT, AVG, optional SUM for total revenue snapshot
--
-- Pseudocode:
--   EXTRACT hour from pickup timestamp
--   GROUP BY hour
--   COMPUTE trip_count, avg_fare, avg_total
--   ORDER BY hour
--
-- Design choice — “hour of pickup” vs “hour of dropoff”:
--   Pickup hour groups trips by when the meter was engaged (trip start).
--

SELECT
    CAST(strftime('%H', tpep_pickup_datetime) AS INTEGER) AS pickup_hour,
    COUNT(*) AS trip_count,
    ROUND(AVG(fare_amount), 2) AS avg_fare_usd,
    ROUND(AVG(total_amount), 2) AS avg_total_usd
FROM
    trips
GROUP BY
    pickup_hour
ORDER BY
    pickup_hour;


-- =============================================================================
-- QUERY 2 — Busiest pickup zones (JOIN zone names)
-- =============================================================================
--
-- Business question:
--   “Which named pickup neighborhoods (TLC zones) generate the most trips and
--    the most total revenue for the month?”
--
-- SQL techniques:
--   - INNER JOIN: trips → taxi_zones on pickup location id
--   - GROUP BY: zone + borough (borough disambiguates duplicate zone labels)
--   - AGGREGATION + ORDER BY + LIMIT: top-N leaderboard
--
-- Pseudocode:
--   FOR each trip:
--       MAP pu_location_id → human-readable zone + borough
--   GROUP BY zone, borough
--   SUM revenue, COUNT trips
--   TAKE top 20
--
-- Design choice — INNER vs LEFT JOIN:
--   INNER JOIN keeps only trips whose pickup id exists in `taxi_zones`.
--   Trips with missing or unknown pickup zone ids are excluded from this result
--   instead of appearing with NULL zone names.
--

SELECT
    z.borough,
    z.zone,
    COUNT(*) AS trip_count,
    ROUND(SUM(t.total_amount), 2) AS total_revenue_usd,
    ROUND(AVG(t.trip_distance), 2) AS avg_trip_miles
FROM
    trips AS t
    INNER JOIN taxi_zones AS z
        ON t.pu_location_id = z.location_id
GROUP BY
    z.borough,
    z.zone
ORDER BY
    trip_count DESC
LIMIT
    25;


-- =============================================================================
-- QUERY 3 — Tip behavior by payment type (with an honest filter)
-- =============================================================================
--
-- Business question:
--   “How do tips differ between payment modes — especially card vs cash?”
--
-- SQL techniques:
--   - FILTERING: focus on rows where a **tip rate** is mathematically defined
--   - GROUP BY: payment_type
--   - CONDITIONAL AGGREGATION: optional split of “card-like” vs “cash”
--
-- Pseudocode:
--   KEEP rows with fare_amount > 0  -- avoid divide-by-zero in tip rate
--   GROUP BY payment_type
--   COMPUTE avg_tip, tip_rate = SUM(tip)/SUM(fare)
--
-- Data limitation:
--   `tip_amount` reflects recorded tips (strongly for card); cash tips are
--   often missing. Low average tips for cash may mostly reflect missing data.
--

SELECT
    t.payment_type,
    COUNT(*) AS trip_count,
    ROUND(AVG(t.tip_amount), 2) AS avg_tip_usd,
    ROUND(
        SUM(t.tip_amount) / NULLIF(SUM(t.fare_amount), 0),
        4
    ) AS tip_to_fare_ratio
FROM
    trips AS t
WHERE
    t.fare_amount > 0
GROUP BY
    t.payment_type
ORDER BY
    trip_count DESC;


-- =============================================================================
-- QUERY 4 — Weekday vs weekend trip profile
-- =============================================================================
--
-- Business question:
--   “Do weekends look materially different from weekdays in volume, distance,
--    and how long trips take?”
--
-- SQL techniques:
--   - CASE expression: bucket Sunday/Saturday vs Mon–Fri
--   - strftime('%w'): 0=Sunday ... 6=Saturday (SQLite convention)
--   - GROUP BY bucket + aggregates
--
-- Pseudocode:
--   LABEL each trip as Weekend or Weekday from pickup date
--   COMPARE trip counts and averages
--
-- Design choice — “week starts Sunday”:
--   That matches SQLite `%w`. If you prefer ISO “week starts Monday,” redefine
--   the CASE with `strftime('%w')` remapping.
--

SELECT
    CASE
        WHEN CAST(strftime('%w', tpep_pickup_datetime) AS INTEGER) IN (0, 6) THEN 'Weekend'
        ELSE 'Weekday'
    END AS day_bucket,
    COUNT(*) AS trip_count,
    ROUND(AVG(trip_distance), 2) AS avg_trip_miles,
    ROUND(AVG(trip_duration_seconds) / 60.0, 2) AS avg_duration_minutes,
    ROUND(AVG(total_amount), 2) AS avg_total_usd
FROM
    trips
GROUP BY
    day_bucket
ORDER BY
    day_bucket;


-- =============================================================================
-- QUERY 5 — Rate code mix (standard vs airport vs “other”)
-- =============================================================================
--
-- Business question:
--   “How much of the month is ‘standard meter’ trips vs airport-rate trips vs
--    other negotiated/special cases — and what do economics look like?”
--
-- SQL techniques:
--   - GROUP BY ratecode_id
--   - FILTERING with HAVING (optional) — not required here
--
-- Pseudocode:
--   GROUP BY ratecode_id
--   COUNT trips
--   SUM revenue
--   COMPUTE avg distance / avg fare
--
-- Optional follow-up in Python:
--   Map `ratecode_id` to short labels from the TLC data dictionary when
--   labeling charts (e.g. 1 = Standard, 2 = JFK).
--

SELECT
    ratecode_id,
    COUNT(*) AS trip_count,
    ROUND(SUM(total_amount), 2) AS total_revenue_usd,
    ROUND(AVG(fare_amount), 2) AS avg_fare_usd,
    ROUND(AVG(trip_distance), 2) AS avg_trip_miles
FROM
    trips
GROUP BY
    ratecode_id
ORDER BY
    trip_count DESC;



-- QUERY 6 — “High-fare pickup zones” vs the city benchmark 
-- Business question:
--   “Which pickup zones have an **average fare clearly above** the overall
--    average fare for the whole month?”
--
-- SQL techniques:
--   - INNER JOIN (trips → zones)
--   - GROUP BY zone
--   - SUBQUERY in HAVING: compare zone average to global average
--
-- Pseudocode:
--   COMPUTE global_avg_fare across all trips (subquery)
--   FOR each pickup zone:
--       COMPUTE zone_avg_fare
--       KEEP zones where zone_avg_fare > global_avg_fare
--   ORDER BY how far above benchmark
--
-- Design choice — HAVING vs WHERE:
--   We filter **after aggregation** (“zones that are high on average”), so HAVING
--   is the correct layer. WHERE would filter raw rows before averages.
--
-- Alternative implementation:
--   The city-wide average can also come from a window function, e.g.
--   `AVG(fare_amount) OVER ()` in a CTE, then compare per-zone averages in an
--   outer query. SQLite supports window functions.
--

SELECT
    z.borough,
    z.zone,
    COUNT(*) AS trip_count,
    ROUND(AVG(t.fare_amount), 2) AS zone_avg_fare_usd
FROM
    trips AS t
    INNER JOIN taxi_zones AS z
        ON t.pu_location_id = z.location_id
GROUP BY
    z.borough,
    z.zone
HAVING
    AVG(t.fare_amount) > (
        SELECT
            AVG(fare_amount)
        FROM
            trips
    )
ORDER BY
    zone_avg_fare_usd DESC
LIMIT
    25;
