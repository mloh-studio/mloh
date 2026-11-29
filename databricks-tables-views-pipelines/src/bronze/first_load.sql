USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:bronze_schema);

DECLARE OR REPLACE VARIABLE first_simulated_change_at TIMESTAMP;
DECLARE OR REPLACE VARIABLE whole_weeks_to_now INT;
DECLARE OR REPLACE VARIABLE shift_days INT;

SET VAR first_simulated_change_at = (
  SELECT min(updated_at)
  FROM (
    SELECT updated_at
    FROM samples.wanderbricks.booking_updates
    ORDER BY updated_at DESC
    LIMIT 2000
  ) AS changes_left_for_simulator
);
SET VAR whole_weeks_to_now = ceil(datediff(SECOND, first_simulated_change_at, current_timestamp()) / 86400.0 / 7);
SET VAR shift_days = whole_weeks_to_now * 7;

CREATE TABLE IF NOT EXISTS booking_updates
CLUSTER BY (updated_at)
COMMENT 'Booking changes exactly as they arrived, plus the time they landed.'
AS
SELECT
  booking_id, booking_update_id,
  date_add(check_in, shift_days)                  AS check_in,
  date_add(check_out, shift_days)                 AS check_out,
  created_at + make_interval(0, 0, 0, shift_days) AS created_at,
  guests_count, property_id, status, total_amount,
  updated_at + make_interval(0, 0, 0, shift_days) AS updated_at,
  user_id,
  current_timestamp() AS _loaded_at
FROM (
  SELECT *, pmod(hash(booking_update_id), 5) = 0 AS held_back_to_arrive_late
  FROM samples.wanderbricks.booking_updates
)
WHERE updated_at + make_interval(0, 0, 0, shift_days) <= current_timestamp()
  AND NOT held_back_to_arrive_late;
