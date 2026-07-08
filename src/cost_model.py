#!/usr/bin/env python3
"""
cost_model.py — Back-of-envelope capacity + monthly cost for the RTAP design,
sized against the $50K/month ceiling. Every input is labeled by source in the
printed output. Prices are BENCHMARKED from public AWS list pricing (us-east-1,
labeled inline) and should be re-checked at build time.
"""

# ---- INPUTS (labeled) ----
EVENTS_PER_DAY   = 50_000_000     # [Observed-from-brief]
SPIKE_MULT       = 10             # [Observed-from-brief]
AVG_EVENT_BYTES  = 900            # [Assumed] typical JSON event w/ context/UA/url
RETENTION_HOT_D  = 30             # [Assumed] hot store (ClickHouse) retention
COMPRESSION      = 0.12           # [Benchmarked] ~8x on columnar analytics events

SECS_PER_DAY = 86_400
avg_eps  = EVENTS_PER_DAY / SECS_PER_DAY
peak_eps = avg_eps * SPIKE_MULT
avg_MBps = avg_eps * AVG_EVENT_BYTES / 1e6
peak_MBps= peak_eps * AVG_EVENT_BYTES / 1e6

# ---- KINESIS (ingest buffer) ----
# 1 shard = 1MB/s or 1000 rec/s ingest. Size for PEAK. [Benchmarked pricing]
shards_by_throughput = -(-int(peak_MBps) // 1)   # ceil MB/s
shards_by_records    = -(-int(peak_eps) // 1000) # ceil rec/s
SHARDS = max(shards_by_throughput, shards_by_records, 1)
KIN_SHARD_HR = 0.015          # [Benchmarked] $/shard-hour
KIN_PUT_M    = 0.014          # [Benchmarked] $/million PUT payload units
kin_shard_cost = SHARDS * KIN_SHARD_HR * 730
kin_put_cost   = (EVENTS_PER_DAY * 30 / 1e6) * KIN_PUT_M
kinesis_total  = kin_shard_cost + kin_put_cost

# ---- COMPUTE (stream processor: ECS Fargate for enrichment/identity) ----
# [Estimated] 8 tasks steady, autoscale to 24 at peak, avg ~10 tasks-month equiv
FARGATE_TASK_MO = 10
VCPU=1; GB=2
FARGATE_VCPU_HR=0.04048; FARGATE_GB_HR=0.004445   # [Benchmarked]
fargate = FARGATE_TASK_MO * 730 * (VCPU*FARGATE_VCPU_HR + GB*FARGATE_GB_HR)

# ---- HOT ANALYTICS STORE (ClickHouse on EC2) ----
monthly_events = EVENTS_PER_DAY * 30
raw_TB  = monthly_events * AVG_EVENT_BYTES / 1e12
stored_TB = raw_TB * COMPRESSION
# 3x m6i.2xlarge cluster + EBS gp3 [Benchmarked/Estimated mix]
CH_NODE_MO = 0.384 * 730          # m6i.2xlarge on-demand [Benchmarked]
ch_compute = 3 * CH_NODE_MO
ch_storage = stored_TB * 1000 * 0.08   # gp3 $/GB-mo [Benchmarked], w/ replication factor in nodes
clickhouse = ch_compute + ch_storage

# ---- S3 (raw event lake, replay + warehouse export source) ----
s3_TB = raw_TB * 1  # keep raw compressed parquet ~ same order; [Estimated]
s3 = s3_TB * 1000 * 0.023  # [Benchmarked] $/GB-mo standard

# ---- REDIS (real-time segment/session state) ----
redis = 2 * 0.226 * 730   # 2x cache.r6g.large [Benchmarked]

# ---- MISC: MSK-free (using Kinesis), API GW / ALB ingest, data transfer, monitoring ----
ingest_edge = 700   # [Estimated] ALB + Lambda/Fargate collector fronting SDK
observability = 500 # [Estimated] CloudWatch/Grafana
buffer_misc = 0

total = kinesis_total + fargate + clickhouse + s3 + redis + ingest_edge + observability

print("=== CAPACITY ===")
print(f"[Estimated] avg EPS           : {avg_eps:,.0f}")
print(f"[Estimated] peak EPS (10x)    : {peak_eps:,.0f}")
print(f"[Estimated] avg throughput    : {avg_MBps:,.2f} MB/s")
print(f"[Estimated] peak throughput   : {peak_MBps:,.2f} MB/s")
print(f"[Estimated] Kinesis shards    : {SHARDS} (max of {shards_by_throughput} by MB/s, {shards_by_records} by rec/s)")
print(f"[Estimated] raw/mo            : {raw_TB:,.2f} TB")
print(f"[Estimated] hot stored (comp) : {stored_TB:,.2f} TB")
print()
print("=== MONTHLY COST (USD) ===")
for name, v in [("Kinesis (shards+PUT)", kinesis_total),("Fargate stream proc", fargate),
                ("ClickHouse (EC2+EBS)", clickhouse),("S3 raw lake", s3),
                ("Redis (rt state)", redis),("Ingest edge (ALB+collector)", ingest_edge),
                ("Observability", observability)]:
    print(f"  {name:<30} ${v:>10,.0f}")
print(f"  {'-'*42}")
print(f"  {'TOTAL':<30} ${total:>10,.0f}")
print(f"  {'CEILING [Observed-from-brief]':<30} ${50000:>10,.0f}")
print(f"  {'HEADROOM':<30} ${50000-total:>10,.0f} ({100*(50000-total)/50000:.0f}%)")
