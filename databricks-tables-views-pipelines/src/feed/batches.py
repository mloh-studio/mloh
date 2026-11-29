from datetime import timedelta


def stamp(rows, sent_at):
    return [
        {
            **row,
            "updated_at": sent_at + timedelta(microseconds=i),
            "created_at": row["created_at"] and min(row["created_at"], sent_at),
        }
        for i, row in enumerate(rows)
    ]


def next_batch(replay, late, sent, size, late_share, resend_share, sent_at, rng):
    new, others = [], []
    for _ in range(size):
        if not replay and not late:
            break
        if sent and rng.random() < resend_share:
            others.append(dict(rng.choice(sent)))
        elif late and (not replay or rng.random() < late_share):
            others.append(late.popleft())
        else:
            new.append(replay.popleft())
    return stamp(new, sent_at) + others


def take_spike(replay, destination):
    seen, spike, rest = set(), [], []
    for row in replay:
        no_earlier_unsent_change = row["booking_id"] not in seen
        seen.add(row["booking_id"])
        ready = no_earlier_unsent_change and row["status"] == "cancelled" and row["destination"] == destination
        (spike if ready else rest).append(row)
    replay.clear()
    replay.extend(rest)
    return spike


def pick_spike_destination(replay, minimum=12):
    sizes = {}
    for row in replay:
        sizes[row["destination"]] = sizes.get(row["destination"], 0) + 1
    ready = {d: len(take_spike(type(replay)(replay), d)) for d in sizes}
    choices = [d for d in sorted(ready) if ready[d] >= minimum]
    return max(choices, key=lambda d: ready[d] / sizes[d], default=None)
