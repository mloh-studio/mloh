USE CATALOG IDENTIFIER(:catalog);

SELECT assert_true(
  count(*) = 0,
  count(*) || ' booking changes have waited more than 5 minutes to reach silver. Is live_feed running?'
)
FROM IDENTIFIER(:bronze_schema || '.booking_updates') AS b
LEFT ANTI JOIN IDENTIFIER(:silver_schema || '.booking_updates_clean') AS c
  ON c.booking_id = b.booking_id AND c.booking_update_id = b.booking_update_id
WHERE b._loaded_at < current_timestamp() - INTERVAL 5 MINUTES
  AND CAST(b.total_amount AS DECIMAL(12, 2)) > 0;
