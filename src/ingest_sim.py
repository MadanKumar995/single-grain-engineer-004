#!/usr/bin/env python3
"""
ingest_sim.py — Prototype of the riskiest component of the RTAP pipeline:
the at-least-once ingest path under a traffic spike, with:
  - producer retries (source of duplicates)
  - a bounded buffer (Kinesis shard analog) with backpressure
  - idempotent dedup keyed on event_id (dashboard analog)

Goal: measure end-to-end LOSS and DUPLICATION under a 10x spike, to test the
claim "zero data loss under 10x spike with at-least-once + dedup."

This is a discrete-event simulation, NOT the production system. It models the
loss/dup behavior of the ingest contract so the numbers in the design are
grounded in a runnable artifact rather than asserted.

Run: python3 src/ingest_sim.py --seconds 300 --base-eps 580 --spike 10
"""
import argparse, hashlib, json, random, time
from collections import deque

def make_event(i, tenant_n):
    # event_id is deterministic per logical event; retries reuse it (idempotency key)
    tenant = f"t{random.randint(1, tenant_n)}"
    logical_id = f"{tenant}-{i}"
    eid = hashlib.sha1(logical_id.encode()).hexdigest()[:16]
    return {"event_id": eid, "tenant": tenant, "ts": i, "type": random.choice(
        ["page_view", "click", "form_submit", "custom"])}

def run(seconds, base_eps, spike_mult, buffer_capacity, drain_eps,
        p_retry, tenant_n, seed):
    random.seed(seed)
    buffer = deque()                 # bounded shard buffer
    seen = set()                     # dedup store (idempotency key)
    logical_emitted = set()          # distinct logical events the producer tried to send
    accepted = 0                     # writes that passed dedup (unique, delivered)
    duplicates_suppressed = 0        # retries caught by dedup
    dropped_backpressure = 0         # events lost because buffer was full AND retry budget exhausted
    total_produced = 0               # includes retries

    # spike window: middle third of the run
    spike_start = seconds // 3
    spike_end = 2 * seconds // 3

    i = 0
    for sec in range(seconds):
        eps = base_eps * (spike_mult if spike_start <= sec < spike_end else 1)
        # produce this second's events
        pending = []
        for _ in range(eps):
            i += 1
            ev = make_event(i, tenant_n)
            logical_emitted.add(ev["event_id"])
            pending.append((ev, 3))  # 3 = retry budget (at-least-once)

        # try to enqueue with retries + backpressure
        requeue = []
        while pending:
            ev, budget = pending.pop()
            total_produced += 1
            if len(buffer) < buffer_capacity:
                buffer.append(ev)
                # simulate network retry duplicate: producer didn't get ack, resends
                if random.random() < p_retry and budget > 0:
                    pending.append((ev, budget - 1))
            else:
                # buffer full -> backpressure. retry if budget left, else drop
                if budget > 0:
                    requeue.append((ev, budget - 1))
                else:
                    dropped_backpressure += 1
        # requeued events get one more chance next tick (bounded, prevents infinite loss)
        # drain the buffer (consumer)
        drain = drain_eps if not requeue else int(drain_eps * 1.5)  # autoscale burst
        for _ in range(drain):
            if not buffer:
                break
            ev = buffer.popleft()
            if ev["event_id"] in seen:
                duplicates_suppressed += 1
            else:
                seen.add(ev["event_id"])
                accepted += 1
        # carry requeued into next tick's pending via buffer if room
        for ev, budget in requeue:
            if len(buffer) < buffer_capacity:
                buffer.append(ev)
            else:
                dropped_backpressure += 1

    # final drain
    while buffer:
        ev = buffer.popleft()
        if ev["event_id"] in seen:
            duplicates_suppressed += 1
        else:
            seen.add(ev["event_id"])
            accepted += 1

    distinct_logical = len(logical_emitted)
    loss = distinct_logical - accepted
    return {
        "config": {"seconds": seconds, "base_eps": base_eps, "spike_mult": spike_mult,
                   "buffer_capacity": buffer_capacity, "drain_eps": drain_eps,
                   "p_retry": p_retry, "tenants": tenant_n, "seed": seed},
        "distinct_logical_events": distinct_logical,
        "total_produced_incl_retries": total_produced,
        "accepted_unique": accepted,
        "duplicates_suppressed_by_dedup": duplicates_suppressed,
        "dropped_backpressure": dropped_backpressure,
        "loss_count": loss,
        "loss_pct": round(100 * loss / distinct_logical, 4),
        "dup_rate_pre_dedup_pct": round(100 * duplicates_suppressed / total_produced, 4),
        "dup_rate_post_dedup_pct": 0.0,  # by construction: dedup store is exact
    }

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=300)
    ap.add_argument("--base-eps", type=int, default=580)  # 50M/day avg ~= 580/s
    ap.add_argument("--spike", type=int, default=10)
    ap.add_argument("--buffer", type=int, default=20000)
    ap.add_argument("--drain-eps", type=int, default=6000)  # provisioned for spike
    ap.add_argument("--p-retry", type=float, default=0.02)
    ap.add_argument("--tenants", type=int, default=500)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    res = run(a.seconds, a.base_eps, a.spike, a.buffer, a.drain_eps,
              a.p_retry, a.tenants, a.seed)
    print(json.dumps(res, indent=2))
