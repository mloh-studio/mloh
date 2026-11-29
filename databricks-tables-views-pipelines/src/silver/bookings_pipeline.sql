CREATE OR REFRESH STREAMING TABLE bookings
COMMENT 'One row per booking, as it looks now (SCD type 1).';

CREATE FLOW bookings_cdc AS AUTO CDC INTO bookings
FROM STREAM(${silver_schema}.booking_updates_clean)
KEYS (booking_id)
SEQUENCE BY STRUCT(updated_at, booking_update_id)
COLUMNS * EXCEPT (booking_update_id, _loaded_at)
STORED AS SCD TYPE 1;

CREATE OR REFRESH STREAMING TABLE booking_history
COMMENT 'Every version of every booking, with __START_AT and __END_AT (SCD type 2).';

CREATE FLOW booking_history_cdc AS AUTO CDC INTO booking_history
FROM STREAM(${silver_schema}.booking_updates_clean)
KEYS (booking_id)
SEQUENCE BY STRUCT(updated_at, booking_update_id)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (booking_update_id, _loaded_at);
