# ADR-007: Adopt Kappa Unified Streaming with 1-Minute Pane State for Sub-50ms Fraud Feature Serving

* **Status:** Accepted
* **Date:** 2026-12-14
* **Target Role Level:** Senior Data Engineer (5–8+ Years)
* **File Path:** `/adrs/007-kappa-streaming-fraud-feature-store.md`

---

## Context & Scale Math
* **Business Context:** A European payment gateway operating out of Copenhagen processes real-time card authorizations across the Nordics and EU. The ML fraud-scoring API requires sub-50ms end-to-end inference using rolling behavioral features (`tx_count_10m`, `sum_amount_1h`, `distinct_merchants_24h`, and `avg_tx_amount_30d`), while ML scientists and risk auditors require exact point-in-time historical feature parity (zero training-serving skew) over a 2-year training horizon.
* **Team Size & Operational Capacity:** 6 senior/mid data and ML platform engineers supporting 12 fraud ML engineers and 24/7 payment authorization infrastructure.
* **Read / Write SLAs:**
  * *Read SLA (Online Feature Serving):* **`p99 < 15 ms`** point lookup latency (leaving `35 ms` for ML model scoring inside the `50 ms` payment authorization budget).
  * *Write SLA (Streaming Freshness):* Event-to-feature update lag **`< 2 seconds`** at `18,000 tx/sec` peak.
  * *Parity SLA:* Strict single-codebase transformation logic shared between online inference and historical ML training backfills.
* **Budget & Stack Constraints:**
  * 100% open-source stack (**Apache Kafka**, **Apache Flink**, **Apache Iceberg**, and **Valkey/Redis Cluster**); maintaining dual batch + streaming transformation codebases (e.g., Spark SQL + Java Flink) is prohibited.
* **Data Volume, State & Cluster Sizing Math:**
  * *Transaction Throughput:* `4,000 tx/sec` steady state (`2.4 MB/s`, `~207 GB/day`); **`18,000 tx/sec`** peak burst (`10.8 MB/s` raw; `32.4 MB/s` across `3x` Kafka replication on `32` partitions).
  * *Historical Footprint:* `~126 billion` transactions/year (`~75.6 TB/year` raw JSON; **`~15 TB/year`** Parquet/ZSTD).
  * *Online Feature Store Sizing (`40,000,000` active cardholders):* At `256 Bytes/card` (`card_token` + 4 aggregates + version timestamp), raw state is `10.24 GB`. With `~2x` key-value index overhead and `3x` replication, total cluster footprint is **`~61.5 GB`**—fitting comfortably in a 3-node **Valkey Cluster** (`3 x 32 GB RAM`) sustaining `36,000+ IOPS` at `< 3 ms` `p99`.
  * *Flink RocksDB Checkpoint Optimization (1-Minute Panes):* Holding 24 hours of raw events in Flink state (`345.6M tx/day * 600 B ≈ 207 GB`) would stall checkpoints. Quantizing the 24-hour window into **`1-minute` panes** (`1,440` max panes/card; `~8M` daily active cards averaging `3` active panes/day = `24M` panes * `64 Bytes`) shrinks total RocksDB state to **`~1.54 GB`**, enabling incremental S3 checkpoints in **`< 500 ms`**.

---

## Decision
Adopt a **Kappa-Style Unified Streaming Architecture** powered by **Apache Kafka + Apache Flink (Stateful Stream Processing with 1-Minute Quantized Panes)** writing simultaneously to two sinks from a single transformation engine:
1. **Online Store (Valkey Cluster):** Low-latency key-value upsert guarded by an atomic Lua `event_ts` monotonicity check to serve `< 15 ms` `p99` authorization lookups.
2. **Offline Feature Log (Apache Iceberg):** Append-only materialized feature-vector log (`fact_card_features_log`) emitted on state updates, enabling exact **`AS-OF` point-in-time joins** for ML training without a separate batch SQL codebase. Compute the slow `30-day` baseline feature via a daily batch job materialized into the same Valkey key at `00:05 UTC`.

---

## Alternatives Considered & Rejected
1. **Classic Lambda Architecture (Separate Spark Batch + Flink Speed Layer):**
   * *Why Rejected:* Violates the hard constraint prohibiting dual codebases; subtle discrepancies in window boundaries and null handling between Spark SQL and Flink inevitably cause silent training-serving skew.
2. **Direct Authorization Lookups Against Apache Iceberg:**
   * *Why Rejected:* Object-store Iceberg metadata resolution and Parquet reads take `200 ms – 2 seconds` (`p99`), exceeding the `15 ms` read SLA by more than `10x`.
3. **Keeping 30-Day Rolling Windows in Live Flink RocksDB State:**
   * *Why Rejected:* Retaining 30 days of per-card state inflates state size to `> 45 GB`, lengthening checkpoint barriers and failover recovery times during `18,000 tx/sec` bursts. Splitting short windows (`10m`, `1h`, `24h`) in Flink from a daily `30d` baseline keeps streaming state lean (`~1.54 GB`).

---

## Consequences & Trade-offs
* **What Gets Better:**
  * Guarantees **zero training-serving skew** via a single unified feature engine, `< 3 ms` `p99` online read latency, and sub-second incremental checkpoints.
* **What Gets Harder:**
  * Updating a feature formula requires a **Kappa historical replay**—re-streaming historical raw transactions from Iceberg through a parallel Flink backfill job into a new versioned feature table (`v2`), requiring high-throughput replay orchestration (`100k+ events/sec`).
  * `1-minute` pane quantization introduces up to `59 seconds` of boundary granularity on rolling window edges (explicitly approved by the Fraud ML team as an acceptable trade-off for `130x` state reduction).

---

## Failure & Recovery Plan
* **Flink Incremental Checkpoints & Unaligned Barriers:** Configure incremental RocksDB checkpoints to object storage every `10 seconds` with unaligned checkpoints enabled so backpressure during `18,000 tx/sec` bursts never blocks checkpoint completion.
* **Monotonic Overwrite Protection in Valkey:** Execute all Valkey feature writes via a server-side Lua script that updates a card's vector *only* if `incoming.as_of_ts_sec >= existing.as_of_ts_sec`, preventing late or replayed events from overwriting newer real-time state.
