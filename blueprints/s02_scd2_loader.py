### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 2 of 10 [Entry Level]: Daily OLTP-to-Warehouse Ingestion & SCD Type 2 Dimension Modeling

## 1. The Prompt & Constraints
* **Role Target:** Entry-Level Data Engineer (0–2 Years)
* **Business Context:** A subscription SaaS company runs its production application on PostgreSQL. The BI team needs a nightly analytical pipeline to track customer subscription tiers (`Free`, `Pro`, `Enterprise`) over time so finance can accurately attribute historical revenue when customers upgrade or downgrade.
* **Scale & Volume:**
  * Total customer table size: `2,000,000` active/historical users.
  * Average row size: `250 Bytes`.
  * Daily mutation rate: `2%` of users either sign up or change their subscription tier (`40,000` changed/new records per day).
  * Retention requirement: `5 years` of full historical state changes.
* **Constraints:**
  * Production PostgreSQL read-replica allows analytical extraction queries only during a **30-minute maintenance window** (`02:00–02:30 UTC`).
  * No Change Data Capture (CDC) log-mining tools (like Debezium/Kafka) are permitted yet; extraction must use SQL watermark polling (`updated_at`).
  * Target warehouse: Local/cloud **DuckDB** analytical database.

---

## 2. Back-of-the-Envelope Scale Math
* **Initial Full Snapshot Size (Day 0):**
  \[\text{2,000,000 rows} \times \text{250 Bytes} = 500,000,000\text{ Bytes} \approx \mathbf{500\text{ MB}}\]
* **Daily Incremental Extract Volume (2% Churn/Updates):**
  \[\text{40,000 rows/day} \times \text{250 Bytes} = 10,000,000\text{ Bytes/day} \approx \mathbf{10\text{ MB/day}}\]
* **5-Year Cumulative SCD Type 2 Table Growth:**
  * Every update expires 1 old row and inserts 1 new row (net +1 row per mutation/insert):
  \[\text{2,000,000 initial} + (\text{40,000 rows/day} \times 365 \times 5) = 2,000,000 + 73,000,000 = \mathbf{75,000,000\text{ total rows}}\]
  \[\text{75,000,000 rows} \times \text{250 Bytes} \approx \mathbf{18.75\text{ GB}}\text{ uncompressed (}\approx \mathbf{4–6\text{ GB}}\text{ compressed in DuckDB)}\]
* **Extraction Window Throughput Requirement:**
  * Extracting `10 MB` (or even a full `500 MB` fallback) over a standard `100 Mbps` (`12.5 MB/s`) internal network link takes **< 1 second** (incremental) to **~40 seconds** (full), comfortably fitting inside the 30-minute SLA.

---

## 3. Model Answer: Architecture Decision Record (ADR-002)
* **Status:** Accepted
* **Decision:** Implement an **incremental watermark extraction** (`WHERE updated_at >= last_successful_watermark - INTERVAL '15 minutes'`) paired with a **Slowly Changing Dimension Type 2 (SCD Type 2)** merge pattern in DuckDB using surrogate keys (`user_sk`), row hashes (`row_hash`), `valid_from`, `valid_to`, and `is_current` flags.
* **Alternatives Considered & Rejected:**
  1. *Truncate & Reload Daily (SCD Type 1):* Destroys historical subscription states; finance cannot calculate historical MRR accurately after a user downgrades.
  2. *Daily Full Table Snapshots (`snapshot_date` partitioning):* Storing 2M rows every day for 5 years creates \(2,000,000 \times 1,825 = \mathbf{3.65\text{ billion rows}}\) (~912 GB uncompressed) vs. **75M rows** (~18.75 GB) with SCD Type 2—a **~48x storage bloat** for mostly unchanged rows.
  3. *Strict `>` Watermark Without Overlap Window:* Vulnerable to missing in-flight transactions whose `updated_at` timestamp was assigned before commit time. A 15-minute lookback overlap + hash deduplication prevents silent data loss.
* **Trade-offs & Consequences:**
  * *Gain:* Compact historical storage, exact point-in-time (`AS OF`) joins, and minimal load on the OLTP replica.
  * *Loss:* Intra-day state changes (e.g., upgrading and downgrading within the same day) are collapsed into the end-of-day state; hard `DELETE`s in Postgres are invisible to `updated_at` polling (must use soft-deletes `deleted_at`).
* **Failure & Recovery Plan:**
  * Wrap the SCD Type 2 close-and-insert step inside a single **ACID database transaction** in DuckDB.
  * Store the high-watermark in a metadata audit table *only* after the transaction commits; on failure, re-running automatically re-pulls from the last committed watermark idempotently.

---

## 4. Python OOP Reference Implementation (Transactional SCD Type 2 Loader)
```python
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
import duckdb


@dataclass(frozen=True)
class Scd2Config:
    db_path: str
    target_table: str = "dim_customers"
    lookback_minutes: int = 15


class DimensionLoader(ABC):
    @abstractmethod
    def apply_batch(self, batch_rows: list[dict], run_ts: datetime) -> int:
        pass


class DuckDbScd2CustomerLoader(DimensionLoader):
    """Idempotent, transactional SCD Type 2 processor using cryptographic row hashing."""

    def __init__(self, config: Scd2Config) -> None:
        self._config = config
        self._conn = duckdb.connect(self._config.db_path)
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {self._config.target_table} (
                user_sk VARCHAR PRIMARY KEY,
                user_id INTEGER NOT NULL,
                plan_tier VARCHAR NOT NULL,
                country_code VARCHAR NOT NULL,
                row_hash VARCHAR NOT NULL,
                valid_from TIMESTAMP NOT NULL,
                valid_to TIMESTAMP NOT NULL,
                is_current BOOLEAN NOT NULL
            );
        """)

    @staticmethod
    def compute_hash(plan_tier: str, country_code: str) -> str:
        payload = f"{plan_tier.strip().upper()}|{country_code.strip().upper()}"
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @staticmethod
    def compute_surrogate_key(user_id: int, valid_from: datetime) -> str:
        raw = f"{user_id}:{valid_from.isoformat()}"
        return hashlib.md5(raw.encode("utf-8")).hexdigest()

    def apply_batch(self, batch_rows: list[dict], run_ts: datetime) -> int:
        if not batch_rows:
            return 0

        enriched = [
            (
                self.compute_surrogate_key(r["user_id"], run_ts),
                r["user_id"],
                r["plan_tier"],
                r["country_code"],
                self.compute_hash(r["plan_tier"], r["country_code"]),
                run_ts,
                datetime(9999, 12, 31, 23, 59, 59),
                True,
            )
            for r in batch_rows
        ]

        self._conn.execute("BEGIN TRANSACTION;")
        try:
            self._conn.execute("""
                CREATE TEMP TABLE stg_customers (
                    user_sk VARCHAR, user_id INTEGER, plan_tier VARCHAR,
                    country_code VARCHAR, row_hash VARCHAR,
                    valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN
                );
            """)
            self._conn.executemany(
                "INSERT INTO stg_customers VALUES (?, ?, ?, ?, ?, ?, ?, ?)", enriched
            )

            # 1. Expire current records whose tracked attributes changed
            self._conn.execute(f"""
                UPDATE {self._config.target_table} AS tgt
                SET valid_to = stg.valid_from,
                    is_current = FALSE
                FROM stg_customers AS stg
                WHERE tgt.user_id = stg.user_id
                  AND tgt.is_current = TRUE
                  AND tgt.row_hash <> stg.row_hash;
            """)

            # 2. Insert brand-new users or new versions of changed users (idempotent)
            self._conn.execute(f"""
                INSERT INTO {self._config.target_table}
                SELECT stg.*
                FROM stg_customers AS stg
                LEFT JOIN {self._config.target_table} AS tgt
                  ON tgt.user_id = stg.user_id
                 AND tgt.is_current = TRUE
                WHERE tgt.user_id IS NULL;
            """)

            inserted_count = self._conn.execute("SELECT COUNT(*) FROM stg_customers").fetchone()[0]
            self._conn.execute("DROP TABLE stg_customers;")
            self._conn.execute("COMMIT;")
            return inserted_count
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise

    def get_safe_watermark(self, last_committed_ts: datetime) -> datetime:
        return last_committed_ts - timedelta(minutes=self._config.lookback_minutes)
```

