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

---

## 4. Python OOP Reference Implementation (See Paired Python Block Below)
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass
from typing import Deque


@dataclass(frozen=True)
class CardTransaction:
    tx_id: str
    card_token: str
    merchant_id: str
    amount_cents: int
    event_ts_sec: int


@dataclass(frozen=True)
class FraudFeatureVector:
    card_token: str
    as_of_ts_sec: int
    tx_count_10m: int
    sum_amount_1h_cents: int
    distinct_merchants_24h: int


@dataclass
class MinutePane:
    minute_epoch: int
    tx_count: int = 0
    sum_amount_cents: int = 0
    merchants: set[str] | None = None

    def initialize_merchants(self) -> set[str]:
        if self.merchants is None:
            self.merchants = set()
        return self.merchants


class FeatureProcessor(ABC):
    @abstractmethod
    def process_event(self, tx: CardTransaction) -> FraudFeatureVector:
        pass


class UnifiedPaneFeatureEngine(FeatureProcessor):
    """Single-source-of-truth stateful feature calculator using 1-minute quantized panes."""

    PANE_WIDTH_SEC = 60
    MAX_RETENTION_SEC = 86_400

    def __init__(self) -> None:
        self._state: dict[str, Deque[MinutePane]] = {}
        self._watermarks: dict[str, int] = {}

    def _evict_expired_panes(self, panes: Deque[MinutePane], current_ts: int) -> None:
        cutoff_minute = (current_ts - self.MAX_RETENTION_SEC) // self.PANE_WIDTH_SEC
        while panes and panes[0].minute_epoch < cutoff_minute:
            panes.popleft()

    def _get_or_insert_pane(self, panes: Deque[MinutePane], event_minute: int) -> MinutePane:
        if not panes or panes[-1].minute_epoch < event_minute:
            pane = MinutePane(minute_epoch=event_minute)
            panes.append(pane)
            return pane
        if panes[-1].minute_epoch == event_minute:
            return panes[-1]
        for existing in panes:
            if existing.minute_epoch == event_minute:
                return existing
        pane = MinutePane(minute_epoch=event_minute)
        panes.append(pane)
        sorted_panes = sorted(panes, key=lambda p: p.minute_epoch)
        panes.clear()
        panes.extend(sorted_panes)
        return pane

    def process_event(self, tx: CardTransaction) -> FraudFeatureVector:
        panes = self._state.setdefault(tx.card_token, deque())
        watermark = max(self._watermarks.get(tx.card_token, 0), tx.event_ts_sec)
        self._watermarks[tx.card_token] = watermark
        if tx.event_ts_sec < watermark - self.MAX_RETENTION_SEC:
            return self._materialize_vector(tx.card_token, panes, watermark)
        event_minute = tx.event_ts_sec // self.PANE_WIDTH_SEC
        target_pane = self._get_or_insert_pane(panes, event_minute)
        target_pane.tx_count += 1
        target_pane.sum_amount_cents += tx.amount_cents
        target_pane.initialize_merchants().add(tx.merchant_id)
        self._evict_expired_panes(panes, watermark)
        return self._materialize_vector(tx.card_token, panes, watermark)

    def _materialize_vector(
        self, card_token: str, panes: Deque[MinutePane], as_of_ts: int
    ) -> FraudFeatureVector:
        min_10m = (as_of_ts - 600) // self.PANE_WIDTH_SEC
        min_1h = (as_of_ts - 3600) // self.PANE_WIDTH_SEC
        min_24h = (as_of_ts - 86_400) // self.PANE_WIDTH_SEC
        count_10m = 0
        sum_1h = 0
        merchants_24h: set[str] = set()
        for pane in reversed(panes):
            if pane.minute_epoch < min_24h:
                break
            if pane.merchants:
                merchants_24h.update(pane.merchants)
            if pane.minute_epoch >= min_1h:
                sum_1h += pane.sum_amount_cents
            if pane.minute_epoch >= min_10m:
                count_10m += pane.tx_count
        return FraudFeatureVector(
            card_token=card_token,
            as_of_ts_sec=as_of_ts,
            tx_count_10m=count_10m,
            sum_amount_1h_cents=sum_1h,
            distinct_merchants_24h=len(merchants_24h),
        )
