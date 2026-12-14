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

---

## 4. Python OOP Reference Implementation (Isolated Skew-Salted Join Engine)
```python
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F


@dataclass(frozen=True)
class SkewJoinConfig:
    join_key: str = "user_id"
    salt_buckets: int = 50
    skew_row_threshold: int = 100_000


class DistributedJoinStrategy(ABC):
    @abstractmethod
    def execute(self, left_df: DataFrame, right_df: DataFrame) -> DataFrame:
        pass


class IsolatedSaltedSkewJoin(DistributedJoinStrategy):
    """
    Detects hot keys exceeding `skew_row_threshold`, isolates them for N-way salted join,
    and executes a standard un-salted join for normal keys to avoid unnecessary data explosion.
    """

    def __init__(self, spark: SparkSession, config: SkewJoinConfig) -> None:
        self._spark = spark
        self._config = config

    def _detect_hot_keys(self, df: DataFrame) -> list[str]:
        key = self._config.join_key
        hot_rows = (
            df.groupBy(key)
            .count()
            .filter(F.col("count") >= self._config.skew_row_threshold)
            .select(key)
            .collect()
        )
        return [row[key] for row in hot_rows if row[key] is not None]

    def execute(self, left_df: DataFrame, right_df: DataFrame) -> DataFrame:
        key = self._config.join_key
        buckets = self._config.salt_buckets

        # Normalize NULL keys to a sentinel so they don't bypass join/salting
        left_clean = left_df.withColumn(key, F.coalesce(F.col(key), F.lit("__NULL_KEY__")))
        right_clean = right_df.withColumn(key, F.coalesce(F.col(key), F.lit("__NULL_KEY__")))

        hot_keys = self._detect_hot_keys(left_clean)
        if not hot_keys:
            return left_clean.join(right_clean, on=key, how="left")

        hot_keys_lit = F.array([F.lit(k) for k in hot_keys])
        is_hot_left = F.array_contains(hot_keys_lit, F.col(key))
        is_hot_right = F.array_contains(hot_keys_lit, F.col(key))

        # 1. Normal path: un-salted standard join (zero replication overhead)
        left_normal = left_clean.filter(~is_hot_left)
        right_normal = right_clean.filter(~is_hot_right)
        joined_normal = left_normal.join(right_normal, on=key, how="left")

        # 2. Skewed path: distribute left randomly across [0..N-1], explode right [0..N-1]
        left_skewed = left_clean.filter(is_hot_left).withColumn(
            "_salt", (F.rand(seed=42) * buckets).cast("int")
        )
        right_skewed = (
            right_clean.filter(is_hot_right)
            .withColumn("_salt_array", F.sequence(F.lit(0), F.lit(buckets - 1)))
            .withColumn("_salt", F.explode(F.col("_salt_array")))
            .drop("_salt_array")
        )

        joined_skewed = left_skewed.join(
            right_skewed, on=[key, "_salt"], how="left"
        ).drop("_salt")

        return joined_normal.unionByName(joined_skewed)
```
