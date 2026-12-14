### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 4 of 10 [Mid Level]: Real-Time CDC Ingestion & Hard-Delete Propagation (OLTP to Lakehouse)

## 1. The Prompt & Constraints
* **Role Target:** Mid-Level Data Engineer (2–5 Years)
* **Business Context:** A fintech lending platform runs its core loan-origination database on PostgreSQL. Risk and compliance teams need near-real-time visibility (within **5 minutes**) into loan application statuses, including **hard deletes** (`DELETE` statements) executed for GDPR erasure requests, without placing heavy query load on the primary OLTP database.
* **Scale & Volume:**
  * Base `loan_applications` table size: `50,000,000` rows (`~600 Bytes` per row).
  * Steady-state mutation rate: `300 writes/sec` (`60% INSERT`, `35% UPDATE`, `5% DELETE`).
  * Peak burst rate (end-of-month processing): `2,500 writes/sec` for 30 minutes.
* **Constraints:**
  * End-to-end latency SLA: `<= 5 minutes` from Postgres commit to queryable Lakehouse table (**Apache Iceberg**).
  * Primary PostgreSQL CPU overhead from extraction must stay `< 5%`.
  * Out-of-order delivery across Kafka partitions during broker failovers must **not** overwrite newer row states with stale updates (`LSN` / transaction ordering must be respected).

---

## 2. Back-of-the-Envelope Scale Math
* **Initial Snapshot Footprint:**
  \[\text{50,000,000 rows} \times \text{600 Bytes} = 30,000,000,000\text{ Bytes} \approx \mathbf{30\text{ GB}}\text{ raw (}\approx \mathbf{8–10\text{ GB}}\text{ Parquet/ZSTD)}\]
* **Daily Change Data Capture (CDC) Event Volume:**
  \[\text{300 writes/sec} \times 86,400\text{ sec/day} = \mathbf{25,920,000\text{ CDC events/day}}\]
  * Including Debezium JSON/Avro envelope overhead (`before`, `after`, `source.lsn`, `op` $\approx 1.2\text{ KB/event}$):
  \[\text{25.92M events/day} \times 1.2\text{ KB} \approx \mathbf{31.1\text{ GB/day}}\text{ raw Kafka log throughput}\]
* **Peak Burst Throughput (30-Minute Spike):**
  \[\text{2,500 events/sec} \times 1.2\text{ KB} = \mathbf{3.0\text{ MB/sec}}\text{ (}\approx \mathbf{540\text{ MB}}\text{ over 30 minutes)}\]
* **Micro-Batch Merge Window Size (2-Minute Cadence to Meet 5-Minute SLA):**
  * Steady state per 2-minute micro-batch: \(300 \times 120 = \mathbf{36,000\text{ events}}\) (`~43 MB` raw).
  * Peak burst per 2-minute micro-batch: \(2,500 \times 120 = \mathbf{300,000\text{ events}}\) (`~360 MB` raw).
* **WAL Retention Risk Math:**
  * At `3 MB/sec` peak WAL generation, a 4-hour downstream consumer outage accumulates \(3\text{ MB/s} \times 14,400\text{ s} \approx \mathbf{43.2\text{ GB}}\) of unconsumed PostgreSQL WAL segments—requiring strict replication slot disk alerts (`max_slot_wal_keep_size`).

---

## 3. Model Answer: Architecture Decision Record (ADR-004)
* **Status:** Accepted
* **Decision:** Deploy **log-based Change Data Capture (Debezium + PostgreSQL Logical Replication)** streaming into **Apache Kafka** (partitioned strictly by primary key `loan_id`), consumed by a **2-minute micro-batch writer** executing **LSN-ordered `MERGE INTO` (Upsert + Physical Delete)** against an **Apache Iceberg** table configured with **Merge-on-Read (`merge-on-read`)** delete files.
* **Alternatives Considered & Rejected:**
  1. *JDBC Timestamp Polling (`updated_at` every 2 mins):* Fails on two hard constraints: (a) silently misses physical `DELETE`s (violating GDPR compliance), and (b) polling a 50M-row table every 120 seconds causes index/I/O contention on Postgres.
  2. *Copy-on-Write (`copy-on-write`) Iceberg Mode at 2-Minute Frequency:* Rewriting entire 256 MB Parquet data files every 2 minutes for just 36,000 scattered row updates causes massive write amplification and causes micro-batches to miss the 5-minute SLA. **Merge-on-Read (`MoR`)** writes lightweight positional/equality delete files immediately and defers heavy file compaction asynchronously.
  3. *Kafka Partitioning by Random / Round-Robin:* Breaks per-key ordering; an `INSERT` and subsequent `UPDATE` or `DELETE` for the same `loan_id` could land on different partitions and be applied out of order. Partitioning by `hash(loan_id)` + ordering by Postgres Log Sequence Number (`source.lsn`) guarantees deterministic state resolution.
* **Trade-offs & Consequences:**
  * *Gain:* `< 5%` Postgres CPU overhead (reads sequential WAL), full propagation of hard `DELETE`s, and sub-5-minute analytical freshness.
  * *Loss:* Operational complexity increases significantly—requires monitoring PostgreSQL replication slot lag (to prevent disk-full outages) and scheduling asynchronous Iceberg compaction jobs to prevent read degradation from accumulated delete files.
* **Failure & Recovery Plan:**
  * **PostgreSQL WAL Protection:** Set `max_slot_wal_keep_size = 50GB` on Postgres; if Kafka/Debezium stalls beyond that threshold, drop the slot automatically to protect OLTP uptime and trigger an automated chunked snapshot backfill (`SELECT ... WHERE loan_id BETWEEN x AND y`) using Debezium's incremental snapshotting protocol.
  * **Consumer Crash Recovery:** Commit Kafka consumer offsets *only after* the Iceberg `MERGE INTO` transaction commits (`at-least-once` delivery + deterministic LSN deduplication = `effectively-once` state).

---

## 4. Python OOP Reference Implementation (LSN-Ordered CDC Micro-Batch Applier)
```python
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Literal
import duckdb


CdcOp = Literal["c", "u", "d", "r"]  # create, update, delete, read(snapshot)


@dataclass(frozen=True)
class CdcEvent:
    loan_id: str
    applicant_id: str
    status: str
    amount_cents: int
    op: CdcOp
    lsn: int  # PostgreSQL Log Sequence Number for strict ordering


class CdcSinkApplier(ABC):
    @abstractmethod
    def apply_micro_batch(self, events: list[CdcEvent]) -> dict[str, int]:
        pass


class IcebergStyleCdcApplier(CdcSinkApplier):
    """
    Applies a micro-batch of CDC events to a target analytical table using
    LSN-based latest-state collapsing to guarantee idempotency and out-of-order safety.
    """

    def __init__(self, db_path: str, target_table: str = "fact_loan_applications") -> None:
        self._conn = duckdb.connect(db_path)
        self._target_table = target_table
        self._init_target()

    def _init_target(self) -> None:
        self._conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {self._target_table} (
                loan_id VARCHAR PRIMARY KEY,
                applicant_id VARCHAR NOT NULL,
                status VARCHAR NOT NULL,
                amount_cents BIGINT NOT NULL,
                last_applied_lsn BIGINT NOT NULL
            );
        """)

    def apply_micro_batch(self, events: list[CdcEvent]) -> dict[str, int]:
        if not events:
            return {"upserted": 0, "deleted": 0}

        rows = [
            (e.loan_id, e.applicant_id, e.status, e.amount_cents, e.op, e.lsn)
            for e in events
        ]

        self._conn.execute("BEGIN TRANSACTION;")
        try:
            self._conn.execute("""
                CREATE TEMP TABLE stg_cdc (
                    loan_id VARCHAR,
                    applicant_id VARCHAR,
                    status VARCHAR,
                    amount_cents BIGINT,
                    op VARCHAR,
                    lsn BIGINT
                );
            """)
            self._conn.executemany("INSERT INTO stg_cdc VALUES (?, ?, ?, ?, ?, ?)", rows)

            # Collapse multiple mutations for the same loan_id within the batch to highest LSN
            self._conn.execute("""
                CREATE TEMP TABLE stg_latest AS
                SELECT loan_id, applicant_id, status, amount_cents, op, lsn
                FROM stg_cdc
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY loan_id
                    ORDER BY lsn DESC
                ) = 1;
            """)

            # 1. Propagate physical DELETEs where incoming LSN is newer than target LSN
            self._conn.execute(f"""
                DELETE FROM {self._target_table} AS tgt
                USING stg_latest AS src
                WHERE tgt.loan_id = src.loan_id
                  AND src.op = 'd'
                  AND src.lsn > tgt.last_applied_lsn;
            """)
            deleted_count = self._conn.execute("SELECT changes()").fetchone()[0]

            # 2. Upsert creates/updates only if incoming LSN > existing target LSN
            self._conn.execute(f"""
                INSERT INTO {self._target_table} (loan_id, applicant_id, status, amount_cents, last_applied_lsn)
                SELECT loan_id, applicant_id, status, amount_cents, lsn
                FROM stg_latest
                WHERE op IN ('c', 'u', 'r')
                ON CONFLICT (loan_id) DO UPDATE SET
                    applicant_id = excluded.applicant_id,
                    status = excluded.status,
                    amount_cents = excluded.amount_cents,
                    last_applied_lsn = excluded.last_applied_lsn
                WHERE excluded.last_applied_lsn > {self._target_table}.last_applied_lsn;
            """)
            upserted_count = self._conn.execute("SELECT changes()").fetchone()[0]

            self._conn.execute("DROP TABLE stg_latest;")
            self._conn.execute("DROP TABLE stg_cdc;")
            self._conn.execute("COMMIT;")
            return {"upserted": upserted_count, "deleted": deleted_count}
