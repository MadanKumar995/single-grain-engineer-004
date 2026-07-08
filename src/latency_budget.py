#!/usr/bin/env python3
"""latency_budget.py — allocate the <5s end-to-end target across stages.
All stage figures [Benchmarked] from typical AWS component p99s or [Estimated];
labeled inline. This is a BUDGET, not a measured trace of the full system."""
stages = [
    ("SDK batch flush interval",        1000, "Assumed", "SDK sends every ~1s; cannot change SDK, so this is fixed"),
    ("Edge collector -> Kinesis PUT",     80, "Benchmarked", "ALB+Fargate PutRecords p99"),
    ("Kinesis propagation",              200, "Benchmarked", "enhanced fan-out consumer p99"),
    ("Stream processor (enrich+identity)",150,"Estimated", "in-memory enrich + Redis lookup"),
    ("ClickHouse async insert visible",  800, "Benchmarked", "async_insert_busy_timeout ~1s p99"),
    ("Dashboard query + push",           300, "Estimated", "materialized view + websocket push"),
]
budget = 5000
used = sum(s[1] for s in stages)
print(f"{'Stage':<38}{'ms':>7}  {'source':<12} note")
print("-"*90)
for name, ms, src, note in stages:
    print(f"{name:<38}{ms:>7}  [{src:<10}] {note}")
print("-"*90)
print(f"{'TOTAL p99 (est)':<38}{used:>7}  vs target {budget} ms")
print(f"{'HEADROOM':<38}{budget-used:>7}  ms")
print()
print("NOTE: SDK flush (1000ms) dominates and is FIXED by the no-SDK-change constraint.")
print("Compute-side p99 budget is", used-1000, "ms of the remaining", budget-1000, "ms.")
