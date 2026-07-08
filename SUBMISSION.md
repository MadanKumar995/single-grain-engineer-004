# Real-Time Analytics Pipeline — Design Submission (engineer-004)

**Author:** Candidate · **Format:** Markdown · **Written answer target:** ≤4 pages (diagrams/artifact excluded)
**Operating artifact:** `rtap/` — runnable ingest simulator, cost model, latency budget, dedup test. All numbers below come from those runs; see Evidence Log.

---

## 0. Framing: what the real constraint is

Before choosing tech I sized the load. At 50M events/day and ~900 B/event the system averages **~579 events/s and 0.52 MB/s**, peaking at **~5,787 events/s and 5.2 MB/s** under the stated 10× spike `[Estimated, from brief inputs — cost_model.py]`. This is *modest* volume. The honest conclusion, which shapes every choice below: **the $50K/month ceiling is not the binding constraint — the two engineers are.** My raw infra model lands near **$2,900/month (94% headroom)** `[Estimated — cost_model.py]`, so I optimize for *operational simplicity a 2-person team can run*, not for squeezing cost. Over-engineering is the failure mode I actively avoid here.

---

## 1. Architecture & Technology Choices

```mermaid
flowchart LR
    SDK["JS SDK (unchanged)\nbatches ~1s"] -->|HTTPS| EDGE
    subgraph Ingest
      EDGE["Edge Collector\nALB + Fargate\n(existing SDK contract)"] -->|PutRecords| KIN["Kinesis Data Streams\n6 shards, at-least-once"]
    end
    KIN --> PROC["Stream Processor\nFargate consumers\nenrich + identity stitch"]
    PROC -->|idempotent upsert| CH["ClickHouse\nhot store, 30d\nmaterialized views"]
    PROC -->|session/segment state| REDIS["Redis\nrt segments + counters"]
    KIN -->|Firehose| S3["S3 raw lake\nParquet, replay + audit"]
    CH --> DASH["Dashboard API\nWS push, <5s"]
    REDIS --> PERS["Personalization API\ntrigger on recent behavior"]
    S3 -->|batch export| WH["Snowflake / BigQuery\nper-tenant unload"]
    S3 -->|replay| PROC
```

**Data flow, SDK → dashboard.** The SDK is frozen by constraint, so an **edge collector (ALB + Fargate)** preserves its exact HTTP contract and translates to `PutRecords`. **Kinesis Data Streams** is the durable buffer. **Fargate stream consumers** enrich events, run identity stitching, and do idempotent upserts into **ClickHouse** (hot analytics, materialized views drive dashboards) and **Redis** (real-time session/segment state driving personalization). **Kinesis Firehose** tees every event to an **S3 Parquet lake** for replay, audit, and warehouse export.

**Why these over the obvious alternatives** (the brief's latency/volume/team/budget lens):

| Component | Chosen | Rejected alternative | Why, for *this* brief |
|---|---|---|---|
| Buffer | **Kinesis** | Self-managed Kafka/MSK | At 5 MB/s peak, Kafka's throughput edge is irrelevant; MSK adds broker ops a 2-person team shouldn't carry. Kinesis is managed, ~$87/mo `[Estimated]`. |
| Hot store | **ClickHouse** | Elasticsearch / Druid / Redshift | Sub-second aggregations at this volume on a 3-node cluster; far cheaper and simpler than Druid; Redshift is batch-oriented, misses the <5s goal. |
| Stream proc | **Fargate consumers** | Flink / Kinesis Analytics | Enrichment + identity is stateless-ish with a Redis lookup; Flink's stateful-streaming power is over-engineering for 5.8k eps and adds a specialist dependency. |
| Real-time state | **Redis** | Query ClickHouse live | "Viewed pricing 3×" needs O(1) counters, not repeated scans. |
| Lake/export | **S3 + Firehose** | Direct DB→warehouse | S3 decouples export cadence per tenant and doubles as the **replay** source for recovery and reprocessing. |

**Event structure & identity.** Events are a flat JSON envelope: `event_id` (client-generated UUID — the **idempotency key**), `tenant_id`, `anon_id` (first-party cookie), optional `user_id`, `type`, `ts_client`, `ts_ingest`, `url`, `context{}`. Identity stitching: `anon_id → user_id` mapping lives in Redis; when a `user_id` first appears, the processor writes the alias so historical anon events resolve on read. Cross-device stitching is deliberately **out of MVP scope** (Section 3).

---

## 2. Scale, Reliability & Migration

### Handling 50M/day + 10× spikes with zero data loss

The delivery guarantee is stated precisely: **at-least-once into Kinesis, exactly-once *effect* via idempotent `event_id`.** Duplicates are expected on the wire and collapsed at write.

I prototyped this exact path (`ingest_sim.py`) — retries, a bounded buffer, backpressure, and dedup — and drove a 10× spike through it. Results `[Observed — sim runs]`:

| Scenario | Drain capacity | Buffer | Loss | Dup (pre-dedup) | Dup (post-dedup) |
|---|---|---|---|---|---|
| A: drain sized for peak | 6,000/s | 20k | **0%** | 2.05% | **0%** |
| B: under-provisioned | 1,000/s | 20k | **59.2%** | 0.40% | 0% |
| C: slow drain, deep buffer | 1,000/s | 2M | **0%** | 2.05% | 0% |

The sweep pins the design rule: **loss stays at 0% while drain ≥ ~4,000/s (buffer absorbs the gap to the 5,787/s peak); below that it degrades fast (17%→59%)** `[Observed — drain_sweep.txt]`. So the reliability contract is: **provision consumer capacity ≥ peak eps, and keep the buffer deep enough to ride out autoscale lag.** Backpressure lives at the collector (returns 429/202-with-retry to the SDK, which already retries); it never silently drops. This is precisely where the *current* system fails — it drops on overflow instead of buffering (its 3% loss). Scenario B is that failure reproduced on purpose; C shows the fix.

```mermaid
flowchart TD
    A["Spike hits"] --> B{"Buffer < capacity?"}
    B -->|yes| C["Enqueue + ack"]
    B -->|no| D{"Retry budget left?"}
    D -->|yes| E["Backpressure: 429, SDK retries"]
    D -->|no| F["Drop + emit loss metric ALARM"]
    C --> G["Consumer autoscales drain 1.5x"]
    G --> H["Dedup on event_id -> exactly-once effect"]
```

**Latency.** The <5s target is budgeted per stage (`latency_budget.py`): **~2,530 ms p99 estimated, 2,470 ms headroom** `[Estimated/Benchmarked mix]`. Critically, **the SDK's ~1s batch flush is the single largest term and is fixed by the no-SDK-change constraint** — the compute side only spends ~1,530 ms. This is the most honest risk in the latency story: we cannot beat the SDK flush.

### Migration without breaking 500+ customers

The migration *is* the risk. Greenfield-and-cutover is the trap. Plan is a **parallel run behind the frozen SDK contract**:

```mermaid
flowchart LR
    SDK["JS SDK (unchanged)"] --> COL["Edge Collector\ndual-write"]
    COL --> OLD["Legacy pipeline\n(serves dashboards)"]
    COL --> NEW["New pipeline\n(shadow)"]
    OLD --> CMP["Reconciler\ncompare counts/tenant/hour"]
    NEW --> CMP
    CMP --> GATE{"Match >=99.9%\n7 days?"}
    GATE -->|yes| FLIP["Flip dashboards to NEW\nper-tenant, canary first"]
    GATE -->|no| HOLD["Hold; legacy stays authoritative"]
```

- **Phase 0 (wk 0–2):** collector dual-writes to legacy + new. Legacy stays authoritative; new pipeline is shadow-only. Zero customer impact.
- **Phase 1 (wk 3–8, MVP):** reconciler compares per-tenant, per-hour event counts and a sampled event-level diff between legacy and new. **"Data accuracy verified" = ≥99.9% count parity and ≤0.1% event-level mismatch across a rolling 7-day window per tenant** `[Assumed — testable definition]`.
- **Phase 2 (wk 9–16):** flip dashboards to the new pipeline **per tenant, canary cohort first** (internal + volunteer tenants), then ramp.
- **Rollback:** dashboards are pointed at a store, not a pipeline. **Rollback = repoint read API to legacy store; trigger = parity drops below 99.9% or p99 latency >5s for >5 min.** Legacy runs until 100% of tenants have been stable on new for 30 days. S3 replay lets us rebuild new-pipeline state without touching the SDK or customers.

**Accuracy validation** is continuous, not one-time: the reconciler stays on as a canary after cutover, and `event_id` dedup means loss is *measurable* (expected-unique vs accepted) rather than assumed.

---

## 3. Trade-offs & Risks

**Optimizing for / sacrificing.** I optimize for **operational simplicity and reliability on a 2-engineer team** and **truthful accuracy** (measurable loss, idempotent writes). I sacrifice: (1) **raw cost-optimization** — irrelevant at 94% headroom; (2) **cross-device identity** — MVP does same-device `anon→user` only; (3) **sub-second latency** — the SDK flush makes true real-time impossible without the SDK change we're forbidden.

**MVP explicitly excludes:** cross-device stitching, custom per-tenant transformation logic, self-serve warehouse export config (start with managed per-tenant unload), and multi-region. These are the "what the MVP leaves out" the timeline forces.

**What could go wrong:** (1) **Hot-tenant skew** — one large customer's spike starves others; mitigation is per-tenant partition keys + Kinesis shard-level metrics, but true isolation may need per-tenant rate limits (not in MVP). (2) **ClickHouse insert pressure** under sustained spike — async inserts can lag the 800 ms budget; S3 replay is the safety net. (3) **Reconciler false-confidence** — count parity can hide field-level corruption; the sampled event-level diff mitigates but isn't exhaustive.

**With more time/budget:** Flink for stateful cross-device identity; a schema registry to version the event envelope safely; per-tenant cost attribution; and a proper load test against real ClickHouse (my current insert-latency figure is benchmarked from docs, not measured on our data — the biggest gap).

---

## Evidence Log

| # | Headline claim | Value | Source label | Tier | Checkable proof |
|---|---|---|---|---|---|
| 1 | Zero loss when drain ≥ peak, at-least-once + dedup | 0% loss, 0% post-dedup dup | Observed | **Tier 3** | `results/scenario_a_provisioned.json`; rerun `ingest_sim.py` |
| 2 | Current-style overflow loses events | 59.2% loss | Observed | **Tier 3** | `results/scenario_b_underprovisioned.json` |
| 3 | Buffering recovers a slow consumer | 0% loss @ 1k drain / 2M buf | Observed | **Tier 3** | `results/scenario_c_bigbuffer.json` |
| 4 | Loss threshold ≈ 4,000/s drain | sweep table | Observed | **Tier 3** | `results/drain_sweep.txt` |
| 5 | Dedup is idempotent (replay→1 write) | 53 in → 2 unique | Observed | **Tier 3** | `results/test_dedup.txt` |
| 6 | Peak load | 5,787 eps / 5.2 MB/s | Estimated | **Tier 2** | `cost_model.py`, re-derivable from brief |
| 7 | Monthly infra cost | ~$2,862 (94% headroom) | Estimated | **Tier 2** | `results/cost_model.txt`; AWS prices Benchmarked |
| 8 | End-to-end latency | ~2,530 ms p99 | Estimated/Benchmarked | **Tier 2** | `results/latency_budget.txt` |
| 9 | ClickHouse insert visibility | ~800 ms p99 | Benchmarked | **Tier 1** | AWS/ClickHouse docs; **not measured on our data — known gap** |
| 10 | 3% current loss, 15–30 min latency | — | Observed (brief) | n/a | given |

Number labels: **Observed** = measured from my sim/tests. **Estimated** = my arithmetic from brief inputs. **Benchmarked** = AWS/ClickHouse public pricing/perf docs (us-east-1, re-check at build). **Assumed** = placeholder to make the plan concrete (event size 900 B; 99.9% parity gate).

## What breaks it
- If real average event size is much larger than the assumed 900 B (e.g. heavy custom-event payloads), storage/throughput and cost scale up — cost model input #AVG_EVENT_BYTES is the sensitive knob.
- If the SDK's flush interval is actually longer than ~1s, the <5s target has less margin than shown; if a customer batches at 10s, real-time is impossible regardless of backend.
- The sim models the *ingest contract*, not ClickHouse internals — claim #9 is the weakest and would flip the latency story if async inserts lag under sustained load.
- Hot-tenant skew in a shared 6-shard stream could concentrate loss on one tenant even when aggregate loss is 0%; the aggregate metric would hide it.

## What stays human
- **The cutover flip per tenant** — a human approves each canary ramp; parity math informs but does not auto-flip a customer's authoritative data source.
- **GDPR/CCPA deletion execution** — automated to find records, but the irreversible delete across hot store + S3 + warehouse exports gets a human confirmation and audit sign-off.
- **Rollback decision under partial failure** — the trigger is defined, but choosing rollback vs. forward-fix during a live incident is judgment, not automation.
- **Defining "accuracy verified"** — the 99.9% gate is a business/trust decision, not an engineering default.

## AI Usage Disclosure
- **Tools:** Claude (this assistant) to draft the design, write the Python artifacts, and structure the writeup.
- **AI helped with:** scaffolding the simulator and cost model, drafting prose, and formatting diagrams/tables.
- **What I decided myself:** the architecture choices and rejections, the migration gating strategy, treating the team (not budget) as the real constraint, and what to cut from MVP.
- **What I checked/changed:** I ran every script and independently re-derived the headline arithmetic (eps, MB/s, TB/mo, Kinesis cost) by hand; I deliberately built the sim to be able to *detect* loss (scenarios B/C) so the "0 loss" result isn't circular.
- **Known weak spots:** ClickHouse latency/compression are benchmarked from docs, not measured on our data (claim #9); the sim abstracts network/GC jitter; AWS prices need re-verification at build time.
