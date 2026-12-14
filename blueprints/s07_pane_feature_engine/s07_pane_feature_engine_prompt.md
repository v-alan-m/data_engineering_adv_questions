### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 7 of 10 [Senior Level]: Real-Time vs. Batch Hybrid (Kappa/Lambda) & Sub-Second Fraud Feature Store

## 1. The Prompt & Constraints
* **Role Target:** Senior Data Engineer (5–8+ Years)
* **Business Context:** A European payment gateway processes real-time card transactions across the Nordics and EU. Their ML fraud-scoring service needs **sub-50ms point lookups** of rolling behavioral features (`tx_count_10m`, `sum_amount_1h`, `distinct_merchants_24h`, and `avg_tx_amount_30d`) at authorization time, while the ML training and risk-audit team requires **exact point-in-time historical feature parity** (zero training-serving skew) over the past **2 years** of transactions.
* **Scale & Volume:**
  * Transaction throughput: `4,000 tx/sec` steady state; `18,000 tx/sec` peak burst (holiday shopping spikes).
  * Average transaction payload: `600 Bytes`.
  * Historical backfill and training dataset size: `~126 billion` transactions/year (`~75.6 TB/year` raw JSON; `~15 TB/year` Parquet).
* **Constraints:**
  * **Online feature serving SLA:** `p99 < 15 ms` read latency (leaving `35 ms` for ML model inference within the `50 ms` authorization budget).
  * **Streaming processing SLA:** Event-to-feature update lag `< 2 seconds` at `18,000 tx/sec` peak.
  * **Strict Training-Serving Parity:** Offline historical feature generation for ML model retraining must use the **exact same transformation logic** as the online streaming pipeline—maintaining two separate codebases (e.g., SQL batch + Java Flink) is explicitly prohibited.
  * **Open-source stack:** Apache Kafka, Apache Flink (or PyFlink/Bytewax), Apache Iceberg, and Valkey/Redis or ScyllaDB for low-latency serving.

---

## 2. Back-of-the-Envelope Scale Math
* **Network & Event Bus Throughput (`18,000 tx/sec` peak):**
  * Steady state: `4,000 tx/s * 600 B = 2.4 MB/s` (`~207 GB/day`).
  * Peak burst: `18,000 tx/s * 600 B = 10.8 MB/s`.
  * With `3x` Kafka replication factor across brokers: `10.8 MB/s * 3 = 32.4 MB/s` total cluster disk and network write bandwidth (easily handled by 3–5 NVMe-backed Kafka brokers with `32` partitions).
* **Online Feature Store Sizing (Active Cardholders = `40,000,000`):**
  * Per-cardholder feature vector plus metadata key (`card_token` 32B + 4 aggregates/sliding-window buckets + version timestamp `~ 256 Bytes/card`):
    * `40,000,000 cards * 256 Bytes = 10,240,000,000 Bytes` (~`10.24 GB` raw state).
  * Including key-value index overhead (`~2x`) and `3x` high-availability replication:
    * `10.24 GB * 2 * 3 = ~61.5 GB` total cluster footprint.
  * Fits comfortably in a 3-node in-memory **Valkey/Redis Cluster** (`3 x 32 GB RAM`) or NVMe-backed **ScyllaDB**, sustaining `18,000 reads/sec + 18,000 writes/sec = 36,000 IOPS` at `< 3 ms` `p99`.
* **Flink Stateful Window Checkpoint Size (24-Hour Sliding Window):**
  * Storing raw events for 24 hours in Flink state (`345.6M tx/day * 600 B`) would bloat state to `~207 GB` and stall checkpoints.
  * **Pane / Pre-Aggregated Bucket Optimization:** Quantizing the 24-hour window into `1-minute` panes (`1,440` panes max per active card; average active cards/day `~8M` with `~3` active panes/day = `24M` pane entries * `64 Bytes` = **~1.54 GB** total RocksDB state). Incremental checkpoints complete in **< 500 ms**.

---

## 3. Model Answer: Architecture Decision Record (ADR-007)
* **Status:** Accepted
* **Decision:** Adopt a **Kappa-Style Unified Streaming Architecture** powered by **Apache Kafka + Apache Flink (Stateful Stream Processing with 1-Minute Pre-Aggregated Panes)** writing simultaneously to:
  1. **Online Store (Valkey/Redis Cluster):** Low-latency key-value upsert (`SET` with optimistic `event_ts` / `sequence_id` guard) serving the `< 15 ms` `p99` fraud inference API.
  2. **Offline Feature Log (Apache Iceberg):** Append-only materialized feature-vector log (`fact_card_features_log`) emitted on every state transition (or every 1-minute pane close), enabling exact **AS-OF point-in-time joins** for ML training without maintaining a separate batch SQL transformation codebase.
* **Alternatives Considered & Rejected:**
  1. *Classic Lambda Architecture (Separate Spark Batch + Flink Speed Layer):* Violates the core constraint prohibiting dual codebases; subtle differences in session/window boundary handling between Spark SQL and Flink inevitably introduce training-serving skew.
  2. *Querying Apache Iceberg Directly at Authorization Time:* Object-store Iceberg queries take `200 ms – 2 seconds` (`p99`), blowing the `15 ms` read budget by >10x.
  3. *Computing 30-Day Rolling Windows Purely in Streaming State:* Holding 30 days of granular state in Flink inflates RocksDB recovery times during failover. Instead, compute short windows (`10m`, `1h`, `24h`) in streaming state, and join a daily-refreshed `30d` baseline feature materialized into the same key at `00:05 UTC` daily.
* **Trade-offs & Consequences:**
  * *Gain:* Zero training-serving skew (single transformation definition), `< 3 ms` `p99` online reads, and fast incremental Flink checkpoints (`< 500 ms`) via pane pre-aggregation.
  * *Loss:* Recomputing historical features after modifying a feature definition requires **Kappa replay**—re-streaming historical Iceberg raw transactions through a separate Flink backfill job into a new Iceberg feature table version (`v2`), which demands high replay throughput (`~100k+ events/sec` parallel catch-up).
* **Failure & Recovery Plan:**
  * **Flink Checkpoint & Savepoint Strategy:** Enable incremental RocksDB checkpoints to S3/MinIO every `10 seconds` with unaligned checkpoints enabled during backpressure spikes (`18k tx/s`).
  * **Out-of-Order / Replay Overwrite Protection in Valkey/Redis:** Use a Lua script on writes that compares `incoming.last_event_ts >= stored.last_event_ts` before overwriting—preventing late or replayed events from clobbering fresher real-time feature vectors.
