USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:silver_schema);

CREATE OR REPLACE VIEW property_listings
COMMENT 'Properties with their destination. Nothing is stored; the join runs on every query.'
AS
SELECT
  p.property_id, p.title, p.property_type, p.base_price, p.max_guests, p.bedrooms,
  d.destination, d.country
FROM samples.wanderbricks.properties AS p
JOIN samples.wanderbricks.destinations AS d USING (destination_id);

CREATE OR REPLACE VIEW booking_changes_enriched
COMMENT 'Booking changes with their property and destination. The live views and the daily summary both read it, so they count the same way.'
AS
SELECT
  c.booking_update_id, c.booking_id, c.user_id, c.property_id, l.destination, l.country,
  c.status, c.total_amount, c.updated_at, c._loaded_at
FROM booking_updates_clean AS c
JOIN property_listings AS l USING (property_id);
