### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 3 of 10 [Mid Level]: High-Volume Mobile Event Deduplication & Late-Arriving Data

## 1. The Prompt & Constraints
* **Role Target:** Mid-Level Data Engineer (2–5 Years)
* **Business Context:** A mobile fitness app sends user workout telemetry (`workout_id`, `user_id`, `calories`, `event_ts`, `ingested_ts`) to a central event collector. Because users frequently work out in gyms or subways without cellular signal, mobile clients retry failed HTTP requests aggressively—causing **duplicate events** and **late-arriving data** delayed by up to **72 hours**.
* **Scale & Volume:**
  * `120,000,000` raw events ingested per day (`~1,389 events/sec` average, `~5,000 events/sec` peak).
  * Duplicate rate: `~8%` of all incoming events are retries with the exact same `event_id`.
  * Late-arrival distribution: `95%` arrive within 15 minutes; `4.8%` arrive within 24 hours; `0.2%` arrive between 24 and 72 hours late.
  * Average event size: `400 Bytes`.
* **Constraints:**
  * Hourly batch processing pipeline (Airflow/Dagster) writing to an open-source Lakehouse table (**Apache Iceberg** or **Delta Lake** on S3/MinIO).
  * Downstream finance/partner payouts require **exact-once deduplicated counts** by `event_date` (event time, *not* ingestion time).
  * Full-table scans on historical partitions are strictly prohibited due to cost and SLA (`< 5 minutes` per hourly run).

---

## 2. Back-of-the-Envelope Scale Math
* **Daily Raw Ingestion Volume:**
  \[\text{120,000,000 events/day} \times \text{400 Bytes} = 48,000,000,000\text{ Bytes/day} \approx \mathbf{48\text{ GB/day}}\text{ (raw)}\]
* **Hourly Batch Volume:**
  \[\frac{48\text{ GB}}{24\text{ hours}} = \mathbf{2\text{ GB/hour}}\text{ (}\approx \mathbf{5,000,000\text{ events/hour}}\text{)}\]
* **Deduplicated Net Volume (Removing 8% Retries):**
  \[120,000,000 \times (1 - 0.08) = \mathbf{110,400,000\text{ unique events/day}}\text{ (}\approx \mathbf{44.16\text{ GB/day}}\text{ raw, }\approx \mathbf{9–11\text{ GB/day}}\text{ Parquet/ZSTD)}\]
* **Late-Arriving Window Blast Radius (3-Day Partition Touch):**
  * Because `0.2%` of events (`~240,000 events/day`) arrive up to 72 hours late, every hourly run must touch at most **4 daily `event_date` partitions** (`D`, `D-1`, `D-2`, `D-3`).
  * Total records across a 4-day merge window:
    \[4 \times 110.4\text{M} \approx \mathbf{441.6\text{M rows}}\text{ (}\approx \mathbf{40\text{ GB}}\text{ compressed Parquet)}\]
  * Pruning via min/max `event_date` and Bloom filters/iceberg manifest pruning limits each hourly `MERGE` to **~1–2 GB** of rewritten files rather than scanning the multi-terabyte historical table.

---

## 3. Model Answer: Architecture Decision Record (ADR-003)
* **Status:** Accepted
* **Decision:** Partition the target Lakehouse table (**Apache Iceberg**) by **event time (`days(event_ts)`)** rather than ingestion time, and execute hourly **partition-pruned `MERGE INTO` (Upsert) operations** bounded by a rolling **72-hour watermark lookback window**. Any event arriving older than 72 hours is routed to a **Dead-Letter / Late-Audit table** for monthly reconciliation rather than triggering unbounded historical partition rewrites.
* **Alternatives Considered & Rejected:**
  1. *Partition by `ingested_date` + `SELECT DISTINCT` at Query Time:* Forces every BI dashboard query to scan across multiple ingestion partitions to reconstruct a single workout day, destroying query latency and breaking strict SLA guarantees.
  2. *Unbounded Lookback `MERGE` Across All Partitions:* Scanning years of data every hour to catch 0.001% ultra-late mobile packets violates the 5-minute runtime budget and causes severe small-file/metadata churn.
  3. *In-Memory Redis/RocksDB State Store Only (No Lakehouse `MERGE`):* Retaining 72 hours of 64-bit UUIDs (`331.2M keys * ~32 Bytes ≈ 10.6 GB RAM`) works for fast filtering, but without an ACID `MERGE` into Iceberg, crash recovery or backfills risk silent duplicates or lost late records. (Best used as a pre-filter *before* Iceberg `MERGE`).
* **Trade-offs & Consequences:**
  * *Gain:* Exact-once analytical accuracy, bounded compute cost (`O(4 days)` instead of `O(all time)`), and fast time-range queries on `event_date`.
  * *Loss:* Daily metrics for `D-1`, `D-2`, and `D-3` remain mutable for 72 hours before becoming immutable ("finalized"), requiring downstream consumers to understand data freshness SLAs.
* **Failure & Recovery Plan:**
  * Store raw landing files partitioned by `ingested_hour` immutably in a Bronze layer (`s3://bronze/events/ingested_hour=...`).
  * Because the Silver `MERGE INTO` uses deterministic tie-breaking (`ORDER BY ingested_ts ASC, event_id`), re-running any failed hourly DAG task produces the exact same target state (**idempotent backfill**).

---

## 4. Python OOP Reference Implementation (Bounded-Window Event Deduplicator)
```python
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timedelta
import duckdb


@dataclass(frozen=True)
class DeduplicationConfig:
    db_path: str
    silver_table: str = "silver_workout_events"
    dlq_table: str = "dlq_ultra_late_events"
    max_lateness_hours: int = 72


class EventProcessor(ABC):
    @abstractmethod
    def process_hourly_batch(self, bronze_parquet_glob: str, batch_watermark: datetime) -> dict[str, int]:
        pass


class BoundedWindowDeduplicator(EventProcessor):
    """
    Deduplicates raw events intra-batch and against a bounded 72-hour target window,
    routing ultra-late events (>72h) to a DLQ to protect merge SLAs.
    """

    def __init__(self, config: DeduplicationConfig) -> None:
        self._config = config
        self._conn = duckdb.connect(self._config.db_path)
        self._init_tables()

    def _init_tables(self) -> None:
        self._conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {self._config.silver_table} (
                event_id VARCHAR PRIMARY KEY,
                user_id BIGINT NOT NULL,
                workout_id VARCHAR NOT NULL,
                calories DOUBLE NOT NULL,
                event_ts TIMESTAMP NOT NULL,
                event_date DATE NOT NULL,
                ingested_ts TIMESTAMP NOT NULL
            );
        """)
        self._conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {self._config.dlq_table} (
                event_id VARCHAR,
                user_id BIGINT,
                workout_id VARCHAR,
                calories DOUBLE,
                event_ts TIMESTAMP,
                ingested_ts TIMESTAMP,
                dlq_reason VARCHAR
            );
        """)

    def process_hourly_batch(self, bronze_parquet_glob: str, batch_watermark: datetime) -> dict[str, int]:
        cutoff_ts = batch_watermark - timedelta(hours=self._config.max_lateness_hours)
        cutoff_date = cutoff_ts.date()

        self._conn.execute("BEGIN TRANSACTION;")
        try:
            # 1. Intra-batch deduplication keeping earliest ingested record per event_id
            self._conn.execute(f"""
                CREATE TEMP TABLE stg_deduped AS
                SELECT
                    event_id,
                    user_id,
                    workout_id,
                    calories,
                    event_ts,
                    CAST(event_ts AS DATE) AS event_date,
                    ingested_ts
                FROM read_parquet('{bronze_parquet_glob}')
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY event_id
                    ORDER BY ingested_ts ASC
                ) = 1;
            """)

            # 2. Route ultra-late records (> 72h) to DLQ instead of rewriting cold partitions
            self._conn.execute(f"""
                INSERT INTO {self._config.dlq_table}
                SELECT
                    event_id, user_id, workout_id, calories, event_ts, ingested_ts,
                    'EXCEEDED_72H_LATENESS_SLA' AS dlq_reason
                FROM stg_deduped
                WHERE event_ts < TIMESTAMP '{cutoff_ts.isoformat()}';
            """)
            dlq_count = self._conn.execute("SELECT changes()").fetchone()

            # 3. Bounded-window anti-join insert into Silver (partition-pruned by event_date)
            self._conn.execute(f"""
                INSERT INTO {self._config.silver_table}
                SELECT s.*
                FROM stg_deduped AS s
                WHERE s.event_ts >= TIMESTAMP '{cutoff_ts.isoformat()}'
                  AND NOT EXISTS (
                      SELECT 1
                      FROM {self._config.silver_table} AS t
                      WHERE t.event_date >= DATE '{cutoff_date.isoformat()}'
                        AND t.event_id = s.event_id
                  );
            """)
            inserted_count = self._conn.execute("SELECT changes()").fetchone()

            self._conn.execute("DROP TABLE stg_deduped;")
            self._conn.execute("COMMIT;")
            return {"inserted": inserted_count, "dlq_routed": dlq_count}
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise
```

