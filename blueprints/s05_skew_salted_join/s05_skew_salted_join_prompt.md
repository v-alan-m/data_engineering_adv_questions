### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 5 of 10 [Mid Level]: Severe Data Skew & Salted Distributed Joins (PySpark / Distributed Compute)

## 1. The Prompt & Constraints
* **Role Target:** Mid-Level Data Engineer (2–5 Years)
* **Business Context:** An ad-tech attribution pipeline runs a nightly batch job joining **Ad Impressions** (fact table) against **Campaign Metadata** (dimension table) and **User Click Profiles** (large fact-to-fact join) to compute attribution metrics. A handful of viral global campaigns and bot/crawler `user_id`s (`NULL`, `"anonymous"`, and top 5 mega-retailers) account for **65% of all traffic**, causing a single Spark executor task to hang for **3.5 hours** and crash with `java.lang.OutOfMemoryError: GC overhead limit exceeded` while 199 other tasks finish in 90 seconds.
* **Scale & Volume:**
  * `fact_impressions`: `1,500,000,000` rows/day (`~300 Bytes/row` = `450 GB/day` uncompressed; `~90 GB/day` Parquet).
  * `fact_clicks`: `150,000,000` rows/day (`~250 Bytes/row` = `37.5 GB/day` uncompressed; `~8 GB/day` Parquet).
  * `dim_campaigns`: `500,000` rows (`~400 Bytes/row` = `200 MB` uncompressed; `~45 MB` Parquet).
  * Skew profile: Key `user_id = 'ANON_BOT'` alone has `450,000,000` impressions (`135 GB` uncompressed) and `45,000,000` clicks (`11.25 GB` uncompressed).
* **Constraints:**
  * Fixed cluster budget: `20` worker nodes, each with `4 vCPUs` and `16 GB RAM` (`80 cores`, `320 GB` total cluster RAM; executor memory `12 GB` after OS/YARN overhead).
  * Hard pipeline SLA: Nightly job must complete in **under 20 minutes**.
  * Cannot drop `'ANON_BOT'` or `NULL` records—compliance requires attributing them under an `"Unattributed / Bot"` bucket in final reporting.

---

## 2. Back-of-the-Envelope Scale Math
* **Total Daily Shuffle Data Without Skew Mitigation:**
  * Standard Sort-Merge Join between `fact_impressions` (`450 GB` in-memory/shuffle expansion) and `fact_clicks` (`37.5 GB`) hashes all records with `user_id = 'ANON_BOT'` to **1 single partition** (`1 / 200` default shuffle partitions).
  * Single skewed task memory demand:
    \[135\text{ GB (impressions)} + 11.25\text{ GB (clicks)} = \mathbf{146.25\text{ GB}}\text{ deserialized data on ONE executor with }\mathbf{12\text{ GB RAM}}\]
  * Result: Massive disk spill (`> 130 GB` shuffle spill) followed by JVM OOM crash.
* **Dimension Broadcast Feasibility Check (`dim_campaigns`):**
  * Uncompressed in-memory size of `dim_campaigns` (`500k rows * 400 B`): **~200 MB** (plus JVM object overhead \(\approx\) **350–400 MB**).
  * Fits comfortably inside each executor's `12 GB` RAM (`< 3.5%` of heap), completely eliminating shuffle for the dimension join via **Broadcast Hash Join (BHJ)**.
* **Salted Fact-to-Fact Join Math (`Salt Factor N = 50` for Skewed Keys):**
  * Splitting `'ANON_BOT'` across `N = 50` random salt buckets reduces the single-task payload from `146.25 GB` to:
    \[\frac{146.25\text{ GB}}{50} \approx \mathbf{2.92\text{ GB}}\text{ per task (uncompressed) / }\approx \mathbf{600\text{ MB}}\text{ serialized}\]
  * Cost on the right-hand table (`fact_clicks`): Replicating only the skewed keys (`45M` rows = `11.25 GB`) `50x` adds `562.5 GB` virtual rows—**unacceptable** if we salt blindly!
  * **Hybrid / Isolated Skew Optimization:** Isolate `'ANON_BOT'` and `NULL` keys into a separate code path (or aggregate clicks *before* joining on `(user_id, campaign_id, hour_bucket)`). Pre-aggregating `fact_clicks` by `(user_id, campaign_id)` collapses `45M` `'ANON_BOT'` click rows down to just `500,000` rows (`~125 MB`)! Replicating `125 MB` `50x` is only **6.25 GB** total across 80 cores (`~78 MB/core`).

---

## 3. Model Answer: Architecture Decision Record (ADR-005)
* **Status:** Accepted
* **Decision:** Implement a **three-pronged skew-elimination architecture**:
  1. **Broadcast Hash Join (`BROADCAST`)** for `dim_campaigns` (`200 MB`) to remove all dimension shuffle.
  2. **Pre-Aggregation Before Join** on `fact_clicks` grouped by `(user_id, campaign_id)` to collapse high-frequency bot/anonymous keys by ~90x prior to shuffling.
  3. **Isolated Key Salting (`Salt N = 50`)** applied *exclusively* to detected hot keys (keys exceeding `100,000` rows/day, identified via a fast approximate count-min sketch / top-K pre-scan) while passing normal keys through a standard un-salted join (plus enabling Spark Adaptive Query Execution `AQE` skew join optimization as a secondary safety net).
* **Alternatives Considered & Rejected:**
  1. *Increase Executor RAM to 128 GB / Scale Up Cluster:* Violates the fixed cluster budget constraint and still scales linearly/poorly (`O(N)` single-core bottleneck) as viral traffic grows.
  2. *Global Salting Across All Keys (`Salt = 50` on everything):* Multiplies the entire `37.5 GB` `fact_clicks` table by `50x` (`1.875 TB` shuffle), unnecessarily penalizing the 99.9% of normal users whose keys are already evenly distributed.
  3. *Relying Solely on Spark AQE (`spark.sql.adaptive.skewJoin.enabled=true`):* While AQE splits skewed sort-merge partitions automatically in Spark 3.x+, AQE can still struggle when a single key has `450M` rows paired with a many-to-many join explosion before pre-aggregation. Combining **pre-aggregation + isolated salting + AQE** guarantees predictable sub-15-minute execution.
* **Trade-offs & Consequences:**
  * *Gain:* Eliminates OOM crashes, balances CPU utilization evenly across all 80 cores, and cuts runtime from `> 3.5 hours (failed)` to `~11 minutes`.
  * *Loss:* Increases pipeline code complexity (requires maintaining a hot-key threshold registry or dynamic top-K detection step and deterministic salt expansion logic).
* **Failure & Recovery Plan:**
  * Enable Spark speculation (`spark.speculation=true`) to preemptively relaunch straggler tasks on slow/degraded worker nodes.
  * Persist intermediate pre-aggregated `fact_clicks` to local NVMe/object storage scratch space so a failure in the final salted join stage resumes without re-scanning `1.5B` raw impression rows.
