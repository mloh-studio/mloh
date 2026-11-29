CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.daily_booking_activity
COMMENT 'Booking changes per day, destination and status, for the bookings team.'
AS
SELECT
  CAST(updated_at AS DATE)                  AS activity_date,
  destination,
  status,
  count(*)                                  AS changes,
  CAST(sum(total_amount) AS DECIMAL(14, 2)) AS total_amount
FROM ${silver_schema}.booking_changes_enriched
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.bookings_by_destination
COMMENT 'Bookings per destination and current status, for the bookings dashboard.'
AS
SELECT d.destination, b.status, count(*) AS bookings
FROM ${silver_schema}.bookings AS b
JOIN ${silver_schema}.property_listings AS d USING (property_id)
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.month_end_bookings
COMMENT 'Bookings and value by status as they stood at each month end, for finance.'
AS
WITH months AS (
  SELECT DISTINCT last_day(updated_at) AS month_end
  FROM ${silver_schema}.booking_history
  WHERE last_day(updated_at) < current_date()
)
SELECT
  m.month_end,
  h.status,
  count(*)                                    AS bookings,
  CAST(sum(h.total_amount) AS DECIMAL(14, 2)) AS total_amount
FROM months AS m
JOIN ${silver_schema}.booking_history AS h
  ON h.updated_at < date_add(m.month_end, 1)
 AND (h.__END_AT IS NULL OR h.__END_AT.updated_at >= date_add(m.month_end, 1))
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.cancellation_baseline
COMMENT 'Cancellations as a share of all changes per destination over the last 28 full days, for guest operations.'
AS
SELECT
  destination,
  count(*)                                           AS changes,
  count_if(status = 'cancelled')                     AS cancellations,
  CAST(count_if(status = 'cancelled') AS DOUBLE) / count(*) AS cancellation_rate
FROM ${silver_schema}.booking_changes_enriched
WHERE updated_at >= current_date() - INTERVAL 28 DAYS AND updated_at < current_date()
GROUP BY destination;
