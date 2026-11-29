import argparse
import random
import time
from collections import Counter, deque
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batches import next_batch, pick_spike_destination, stamp, take_spike

parser = argparse.ArgumentParser()
parser.add_argument("--table", required=True)
parser.add_argument("--batch_size", type=int, default=5)
parser.add_argument("--interval_seconds", type=float, default=5)
parser.add_argument("--minutes", type=float, default=30)
parser.add_argument("--late_share", type=float, default=0.1)
parser.add_argument("--resend_share", type=float, default=0.02)
parser.add_argument("--spike_at_minute", type=float, default=5)
parser.add_argument("--spike_destination", default="")
args = parser.parse_args()

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
source = "samples.wanderbricks"
schema = spark.table(args.table).drop("_loaded_at").schema

unsent_changes = spark.sql(f"""
    WITH shift_applied_by_first_load AS (
      SELECT any_value(datediff(b.check_in, s.check_in)) AS shift_days, min(b._loaded_at) AS setup_at
      FROM {args.table} AS b
      JOIN {source}.booking_updates AS s USING (booking_id, booking_update_id)
    )
    SELECT
      s.booking_id, s.booking_update_id,
      date_add(s.check_in, shift_days)  AS check_in,
      date_add(s.check_out, shift_days) AS check_out,
      s.created_at + make_interval(0, 0, 0, shift_days) AS created_at,
      s.guests_count, s.property_id, s.status, s.total_amount,
      s.updated_at + make_interval(0, 0, 0, shift_days) AS updated_at,
      s.user_id,
      d.destination,
      s.updated_at + make_interval(0, 0, 0, shift_days) <= setup_at AS is_late
    FROM {source}.booking_updates AS s
    CROSS JOIN shift_applied_by_first_load
    JOIN {source}.properties AS p USING (property_id)
    JOIN {source}.destinations AS d USING (destination_id)
    LEFT ANTI JOIN {args.table} AS b
      ON b.booking_id = s.booking_id AND b.booking_update_id = s.booking_update_id
    ORDER BY updated_at, booking_update_id
""").collect()

rows = [r.asDict() for r in unsent_changes]
replay = deque(r for r in rows if not r["is_late"])
late = deque(r for r in rows if r["is_late"])
rng = random.Random()
rng.shuffle(late)
print(f"To send: {len(replay)} new changes, {len(late)} late ones.")

sent, counts = [], Counter()
started = time.monotonic()
spiked, minutes_logged = False, 0


def now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


while time.monotonic() - started < args.minutes * 60:
    tick = time.monotonic()
    elapsed = (tick - started) / 60
    if not spiked and elapsed >= args.spike_at_minute and replay:
        spiked = True
        place = args.spike_destination or pick_spike_destination(replay)
        batch = stamp(take_spike(replay, place), now())
        print(f"Spike: {len(batch)} cancellations in {place} at {now():%H:%M:%S} UTC." if batch else "No spike: too few cancellations left.")
    else:
        before = (len(replay), len(late))
        batch = next_batch(replay, late, sent, args.batch_size, args.late_share, args.resend_share, now(), rng)
        counts["new"] += before[0] - len(replay)
        counts["late"] += before[1] - len(late)
        counts["resent"] += len(batch) - (before[0] - len(replay)) - (before[1] - len(late))
        if not batch:
            break
    if batch:
        data = [[row[name] for name in schema.names] for row in batch]
        spark.createDataFrame(data, schema).withColumn("_loaded_at", F.current_timestamp()).writeTo(args.table).append()
        sent.extend(batch)
    if int(elapsed) > minutes_logged:
        minutes_logged = int(elapsed)
        print(f"Minute {minutes_logged}: {counts['new']} new, {counts['late']} late, {counts['resent']} resent.", flush=True)
    time.sleep(max(0, args.interval_seconds - (time.monotonic() - tick)))

if not replay and not late:
    print("Nothing left to send. Run bundle destroy and deploy again for a fresh run.")
