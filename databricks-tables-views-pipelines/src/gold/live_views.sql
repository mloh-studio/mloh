USE CATALOG IDENTIFIER(:catalog);
-- Views remember the schema they were created in, so unqualified names below
-- point at silver even though the views live in gold.
USE SCHEMA IDENTIFIER(:silver_schema);

CREATE OR REPLACE VIEW IDENTIFIER(:gold_schema || '.live_activity_last_hour')
COMMENT 'Booking changes in the last 60 minutes per destination and status, for guest operations. A view, so it is as fresh as silver whenever it is read.'
AS
SELECT
  destination,
  status,
  count(*)          AS changes,
  sum(total_amount) AS total_amount,
  max(_loaded_at)   AS newest_loaded_at
FROM booking_changes_enriched
WHERE updated_at > current_timestamp() - INTERVAL 1 HOUR
GROUP BY ALL;

CREATE OR REPLACE VIEW IDENTIFIER(:gold_schema || '.recent_cancellations')
COMMENT 'Cancellations in the last 24 hours, the list guest operations works from. Names and emails stay in users_for_support.'
AS
SELECT
  c.booking_id, c.user_id, c.property_id, l.title, c.destination, c.total_amount,
  c.updated_at AS cancelled_at
FROM booking_changes_enriched AS c
JOIN property_listings AS l USING (property_id)
WHERE c.status = 'cancelled' AND c.updated_at > current_timestamp() - INTERVAL 24 HOURS;

CREATE OR REPLACE VIEW IDENTIFIER(:gold_schema || '.cancellation_spikes')
COMMENT 'Each destination''s cancellation rate in the last hour against its usual rate, for guest operations.'
AS
WITH last_hour AS (
  SELECT
    destination,
    count(*)                       AS changes,
    count_if(status = 'cancelled') AS cancellations
  FROM booking_changes_enriched
  WHERE updated_at > current_timestamp() - INTERVAL 1 HOUR
  GROUP BY destination
),
spike_rule AS (
  SELECT 8 AS min_cancellations, 2 AS times_usual_rate
)
SELECT
  h.destination, h.changes, h.cancellations,
  h.cancellations / h.changes AS cancellation_rate,
  b.cancellation_rate         AS usual_rate,
  coalesce(
    h.cancellations >= r.min_cancellations
      AND b.cancellation_rate > 0
      AND h.cancellations / h.changes >= r.times_usual_rate * b.cancellation_rate,
    false
  ) AS is_spike
FROM last_hour AS h
CROSS JOIN spike_rule AS r
LEFT JOIN IDENTIFIER(:gold_schema || '.cancellation_baseline') AS b USING (destination);
