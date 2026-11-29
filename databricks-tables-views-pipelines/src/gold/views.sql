USE CATALOG IDENTIFIER(:catalog);
-- Views remember the schema they were created in, so unqualified names below
-- point at silver even though the views live in gold.
USE SCHEMA IDENTIFIER(:silver_schema);

CREATE OR REPLACE VIEW IDENTIFIER(:gold_schema || '.users_for_support')
COMMENT 'Users for the support team. Names and emails are masked and business accounts hidden unless you are in support_admins.'
AS
SELECT
  user_id,
  CASE WHEN is_account_group_member('support_admins') THEN name ELSE left(name, 1) || '***' END AS name,
  CASE WHEN is_account_group_member('support_admins') THEN email
       ELSE regexp_replace(email, '^[^@]+', '***') END AS email,
  country, user_type, is_business, company_name, created_at
FROM samples.wanderbricks.users
WHERE is_account_group_member('support_admins') OR NOT is_business;

CREATE OR REPLACE VIEW IDENTIFIER(:gold_schema || '.booking_metrics')
WITH METRICS
LANGUAGE YAML
AS $$
version: 0.1
source: |
  SELECT b.*, l.destination, l.country
  FROM bookings AS b
  JOIN property_listings AS l USING (property_id)
dimensions:
  - name: destination
    expr: destination
  - name: country
    expr: country
  - name: status
    expr: status
  - name: check_in_month
    expr: date_trunc('MONTH', check_in)
measures:
  - name: bookings
    expr: COUNT(1)
  - name: revenue
    expr: SUM(total_amount) FILTER (WHERE status IN ('confirmed', 'completed'))
  - name: avg_booking_value
    expr: AVG(total_amount)
  - name: avg_nights
    expr: AVG(datediff(check_out, check_in))
  - name: cancellation_rate
    expr: COUNT(1) FILTER (WHERE status = 'cancelled') / COUNT(1)
$$;
