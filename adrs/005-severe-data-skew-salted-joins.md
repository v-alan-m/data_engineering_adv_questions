# ADR-005: Adopt Broadcast Dimension Joins, Pre-Aggregation & Isolated Key Salting for Skewed PySpark Attribution

* **Status:** Accepted
* **Date:** 2026-12-14
* **Target Role Level:** Mid-Level Data Engineer (2–5 Years)
* **File Path:** `/adrs/005-severe-data-skew-salted-joins.md`

---

## Context & Scale Math
* **Business Context:** An ad-tech attribution pipeline runs a nightly batch job joining **Ad Impressions** against **Campaign Metadata** and **User Click Profiles**. Five viral global campaigns and bot/crawler `user_id`s (`NULL`, `"ANON_BOT"`) account for **65% of all traffic**, causing a single Spark executor task to hang for `3.5 hours` and crash with `OutOfMemoryError: GC overhead limit exceeded` while 199 peer tasks finish in `90 seconds`.
* **Team Size & Operational Capacity:** 4 data engineers maintaining scheduled PySpark batch pipelines on an open-source Kubernetes/YARN cluster (no dedicated Spark tuning specialist on call).
* **Read / Write SLAs:**
  * *Write SLA:* Nightly batch attribution pipeline must complete in **`< 20 minutes`** (`01:00–01:20 UTC`) so partner billing reports are ready before European market open (`07:00 CET`).
  * *Read SLA:* Daily partner attribution aggregates queried by BI dashboards in `< 2 seconds`.
* **Budget & Hardware Constraints:**
  * Fixed cluster cap: `20` worker nodes (`4 vCPUs`, `16 GB RAM` each = `80 cores`, `320 GB` cluster RAM; `12 GB` usable executor heap after OS/container overhead). Vertical scaling to high-memory nodes is disallowed.
  * Compliance rule: Bot and `NULL` traffic cannot be dropped; it must be attributed under an `"Unattributed / Bot"` reporting bucket.
* **Data Volume & Shuffle Math:**
  * *`fact_impressions`:* `1,500,000,000` rows/day at `300 Bytes/row` = **`450.0 GB/day`** uncompressed (`~90 GB/day` Parquet).
  * *`fact_clicks`:* `150,000,000` rows/day at `250 Bytes/row` = **`37.5 GB/day`** uncompressed (`~8 GB/day` Parquet).
  * *`dim_campaigns`:* `500,000` rows at `400 Bytes/row` = **`200 MB`** uncompressed (`~350–400 MB` JVM heap footprint—fits comfortably inside `12 GB` executor RAM for zero-shuffle broadcast).
  * *Single-Key Skew Explosion:* Key `user_id = 'ANON_BOT'` holds `450M` impressions (`135.0 GB`) + `45M` clicks (`11.25 GB`) = **`146.25 GB`** deserialized data routed to **1 task** on a **`12 GB` executor** (`> 130 GB` disk spill -> OOM crash).
  * *Pre-Aggregation + Isolated Salt (`N = 50`) Math:* Pre-aggregating `fact_clicks` by `(user_id, campaign_id)` collapses `45M` `'ANON_BOT'` clicks down to `500,000` rows (`~125 MB`). Replicating `125 MB` `50x` adds only **`6.25 GB`** total across 80 cores (`~78 MB/core`), while splitting the `135 GB` impressions across `50` buckets reduces peak single-task load from `146.25 GB` to **`~2.7 GB`** (`~550 MB` serialized).

---

## Decision
Implement a **three-stage skew-elimination architecture** in PySpark:
1. **Explicit Broadcast Hash Join (`F.broadcast`)** for `dim_campaigns` (`200 MB`) to eliminate all dimension shuffle overhead.
2. **Pre-Aggregation Before Join** on `fact_clicks` grouped by `(user_id, campaign_id)` to collapse many-to-many bot/crawler click explosions by `~90x` prior to shuffling.
3. **Isolated Key Salting (`Salt N = 50`)** applied *exclusively* to hot keys exceeding `100,000` rows/day (normalizing `NULL` to a sentinel `__NULL_KEY__`), routing normal keys through a standard un-salted join alongside Spark Adaptive Query Execution (`AQE`) skew optimization.

---

## Alternatives Considered & Rejected
1. **Upgrade Cluster to 128 GB RAM Executors:**
   * *Why Rejected:* Violates the fixed cluster hardware budget and fails to fix the fundamental `O(N)` single-core bottleneck—as viral campaign traffic grows `2x`, the single straggler task still stalls the entire job past the `20-minute` SLA.
2. **Global Salting Across All Keys (`Salt = 50` on Entire Tables):**
   * *Why Rejected:* Replicates the entire `37.5 GB` `fact_clicks` table `50x` (`1.875 TB` shuffle), unnecessarily penalizing the `99.9%` of normal user keys that are already evenly distributed.
3. **Relying Solely on Spark Adaptive Query Execution (`spark.sql.adaptive.skewJoin.enabled=true`):**
   * *Why Rejected:* Without pre-aggregating `fact_clicks` first, a single key with `450M` impressions joining `45M` clicks triggers a massive many-to-many Cartesian explosion before AQE partition splitting can mitigate heap pressure.

---

## Consequences & Trade-offs
* **What Gets Better:**
  * Eliminates executor OOM crashes and disk spill, balances CPU utilization evenly across all 80 cluster cores, and cuts nightly runtime from **`> 3.5 hours (failed)`** down to **`~11 minutes`** (well under the `20-minute` SLA).
* **What Gets Harder:**
  * Increases PySpark pipeline code complexity compared to a single naive `.join()`, requiring a dynamic top-K hot-key detection step and deterministic salt-bucket expansion logic (`0..49`).

---

## Failure & Recovery Plan
* **Straggler Speculation & Shuffle Resilience:** Enable `spark.speculation=true` and `spark.shuffle.io.maxRetries=10` so slow or preempted worker pods do not fail the entire stage.
* **Intermediate Checkpoint Persistence:** Persist the pre-aggregated `fact_clicks` DataFrame to fast scratch object storage/NVMe so a transient failure in the final salted join stage resumes without re-scanning `1.5B` raw impression rows; output partitions use dynamic partition overwrite for idempotent retries.
