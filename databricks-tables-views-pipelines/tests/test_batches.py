import random
import sys
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src" / "feed"))
from batches import next_batch, pick_spike_destination, stamp, take_spike

NOW = datetime(2026, 11, 24, 12, 0, 0)
OLD = datetime(2026, 3, 1, 9, 0, 0)


def change(booking_id, status="pending", update_id=1, updated_at=OLD, created_at=OLD, destination="Paris"):
    return {
        "booking_id": booking_id, "booking_update_id": update_id, "status": status,
        "updated_at": updated_at, "created_at": created_at, "destination": destination,
    }


def batch(replay=(), late=(), sent=(), size=5, late_share=0.0, resend_share=0.0):
    return next_batch(deque(replay), deque(late), list(sent), size, late_share, resend_share, NOW, random.Random(1))


def test_stamp_keeps_order_within_a_batch():
    first, second = stamp([change(1, update_id=1), change(1, "confirmed", update_id=2)], NOW)
    assert first["updated_at"] == NOW
    assert second["updated_at"] > first["updated_at"]


def test_stamp_never_puts_created_at_after_send_time():
    later, missing = stamp([change(1, created_at=NOW + timedelta(days=3)), change(2, created_at=None)], NOW)
    assert later["created_at"] == NOW
    assert missing["created_at"] is None


def test_replay_rows_are_sent_in_order_and_stamped():
    rows = batch(replay=[change(1), change(2), change(3)], size=2)
    assert [r["booking_id"] for r in rows] == [1, 2]
    assert rows[0]["updated_at"] == NOW


def test_late_rows_keep_their_old_dates():
    rows = batch(replay=[change(1)], late=[change(2), change(3)], size=2, late_share=1.0)
    assert [(r["booking_id"], r["updated_at"]) for r in rows] == [(2, OLD), (3, OLD)]


def test_resends_are_exact_copies():
    sent = [change(7), change(8)]
    rows = batch(replay=[change(1)], sent=sent, size=3, resend_share=1.0)
    assert len(rows) == 3
    assert all(r in sent for r in rows)


def test_empty_queues_return_no_rows():
    assert batch(sent=[change(1)], resend_share=1.0) == []


def test_spike_skips_bookings_with_an_earlier_unsent_change():
    replay = deque([change(1, update_id=1), change(1, "cancelled", 2), change(2, "cancelled", 3)])
    assert [r["booking_id"] for r in take_spike(replay, "Paris")] == [2]
    assert [(r["booking_id"], r["status"]) for r in replay] == [(1, "pending"), (1, "cancelled")]


def test_spike_leaves_other_destinations_alone():
    replay = deque([change(1, "cancelled", destination="Rome")])
    assert take_spike(replay, "Paris") == []
    assert len(replay) == 1


def test_spike_goes_where_cancellations_stand_out():
    busy = [change(i, "cancelled", destination="Phuket") for i in range(20)]
    busy += [change(i, destination="Phuket") for i in range(100, 400)]
    quiet = [change(i, "cancelled", destination="Abu Dhabi") for i in range(500, 515)]
    quiet += [change(i, destination="Abu Dhabi") for i in range(600, 650)]
    tiny = [change(700, "cancelled", destination="Rome")]
    assert pick_spike_destination(deque(busy + quiet + tiny)) == "Abu Dhabi"


def test_no_spike_destination_when_too_few_cancellations():
    assert pick_spike_destination(deque([change(1, "cancelled")])) is None
