# RTAP Ingest Prototype — Operating Artifact (engineer-004)

Runnable prototype + models backing the design submission. Everything here
produces real output; numbers cited in the written answer come from these runs.

## Reproduce
```bash
python3 src/ingest_sim.py --seconds 300 --base-eps 580 --spike 10 --drain-eps 6000   # 0 loss
python3 src/ingest_sim.py --seconds 300 --base-eps 580 --spike 10 --drain-eps 1000   # 59% loss (failure case)
python3 src/ingest_sim.py --seconds 300 --base-eps 580 --spike 10 --drain-eps 1000 --buffer 2000000  # 0 loss via buffering
python3 src/cost_model.py         # capacity + monthly cost vs $50k ceiling
python3 src/latency_budget.py     # <5s p99 allocation
python3 src/test_dedup.py         # idempotency contract
```

## What each file is
- `src/ingest_sim.py`  — discrete-event sim of the at-least-once ingest path (retries, bounded buffer, backpressure, dedup). Measures LOSS and DUP.
- `src/cost_model.py`  — capacity sizing + monthly AWS cost, inputs labeled by source.
- `src/latency_budget.py` — per-stage p99 allocation against the 5s target.
- `src/test_dedup.py`  — proves replay of one event_id -> one write.
- `results/`           — captured output of the above.

## Scope / honesty
This is a SIMULATION of the ingest contract, not the production system. It exists
to ground the loss/dup/cost/latency claims in something a reviewer can run and
break, not to be the pipeline itself. Prices are AWS list (us-east-1), re-check at build.
