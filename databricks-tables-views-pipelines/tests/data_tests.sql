USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:gold_schema);

DECLARE OR REPLACE VARIABLE settled_before TIMESTAMP;
SET VAR settled_before = CAST(:run_start AS TIMESTAMP) - INTERVAL 5 MINUTES;

SELECT assert_true(
  coalesce(CAST(:run_start AS TIMESTAMP) BETWEEN current_timestamp() - INTERVAL 1 DAY AND current_timestamp(), false),
  'run_start should be when this job started'
);

SELECT assert_true(
  (SELECT count(*) = count(DISTINCT booking_id) FROM IDENTIFIER(:silver_schema || '.bookings')),
  'silver.bookings should have one row per booking'
);

SELECT assert_true(
  (SELECT count(*) FROM (
    SELECT booking_id, status, total_amount, updated_at
    FROM (
      SELECT *,
        row_number() OVER (PARTITION BY booking_id ORDER BY updated_at DESC, booking_update_id DESC) AS newest_first,
        max(_loaded_at) OVER (PARTITION BY booking_id) AS last_loaded_at
      FROM IDENTIFIER(:silver_schema || '.booking_updates_clean')
    )
    WHERE newest_first = 1 AND last_loaded_at < settled_before
    EXCEPT
    SELECT booking_id, status, total_amount, updated_at FROM IDENTIFIER(:silver_schema || '.bookings')
  )) = 0,
  'silver.bookings should show the newest change for each booking'
);

SELECT assert_true(
  (SELECT count(*) FROM (
    SELECT g.month_end, h.booking_id
    FROM (SELECT DISTINCT month_end FROM month_end_bookings) AS g
    JOIN IDENTIFIER(:silver_schema || '.booking_history') AS h
      ON h.updated_at < date_add(g.month_end, 1)
     AND (h.__END_AT IS NULL OR h.__END_AT.updated_at >= date_add(g.month_end, 1))
    GROUP BY ALL HAVING count(*) > 1
  )) = 0,
  'silver.booking_history should have one version per booking at any point in time'
);

SELECT assert_true(
  (SELECT count(*) FROM (
    SELECT c.booking_id
    FROM IDENTIFIER(:silver_schema || '.booking_updates_clean') AS c
    GROUP BY c.booking_id
    HAVING max(c._loaded_at) < settled_before
  ) AS settled
  LEFT JOIN (
    SELECT booking_id, count(*) AS open_versions
    FROM IDENTIFIER(:silver_schema || '.booking_history')
    WHERE __END_AT IS NULL
    GROUP BY booking_id
  ) AS h USING (booking_id)
  WHERE coalesce(open_versions, 0) <> 1) = 0,
  'silver.booking_history should have exactly one open version per booking'
);

SELECT assert_true(
  (SELECT count(*) = count(DISTINCT booking_id, booking_update_id)
   FROM IDENTIFIER(:silver_schema || '.booking_updates_clean')),
  'silver.booking_updates_clean should have each change once, even when bronze has it twice'
);

SELECT assert_true(
  (SELECT count(*) FROM IDENTIFIER(:silver_schema || '.booking_updates_clean') WHERE total_amount <= 0) = 0,
  'silver.booking_updates_clean should have no zero or negative amounts'
);

SELECT assert_true(
  count(*) = 0,
  count(*) || ' day, destination and status groups differ between the live view and daily_booking_activity'
)
FROM (
  SELECT
    CAST(updated_at AS DATE) AS activity_date, destination, status,
    count(*)                              AS live_changes,
    count_if(_loaded_at < settled_before) AS settled_changes
  FROM IDENTIFIER(:silver_schema || '.booking_changes_enriched')
  GROUP BY ALL
) AS live
FULL OUTER JOIN daily_booking_activity AS batch USING (activity_date, destination, status)
WHERE coalesce(batch.changes, 0) NOT BETWEEN coalesce(settled_changes, 0) AND coalesce(live_changes, 0);
