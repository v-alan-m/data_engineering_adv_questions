from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Self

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
            self._conn.execute(
                """
                CREATE TEMP TABLE stg_deduped AS
                SELECT
                    event_id,
                    user_id,
                    workout_id,
                    calories,
                    event_ts,
                    CAST(event_ts AS DATE) AS event_date,
                    ingested_ts
                FROM read_parquet(?)
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY event_id
                    ORDER BY ingested_ts ASC
                ) = 1;
                """,
                [bronze_parquet_glob],
            )

            # 2. Route ultra-late records (> 72h) to DLQ instead of rewriting cold partitions
            dlq_count = self._conn.execute(f"""
                INSERT INTO {self._config.dlq_table}
                SELECT
                    event_id, user_id, workout_id, calories, event_ts, ingested_ts,
                    'EXCEEDED_72H_LATENESS_SLA' AS dlq_reason
                FROM stg_deduped
                WHERE event_ts < TIMESTAMP '{cutoff_ts.isoformat()}';
            """).fetchone()[0]

            # 3. Bounded-window anti-join insert into Silver (partition-pruned by event_date)
            inserted_count = self._conn.execute(f"""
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
            """).fetchone()[0]

            self._conn.execute("DROP TABLE stg_deduped;")
            self._conn.execute("COMMIT;")
            return {"inserted": inserted_count, "dlq_routed": dlq_count}
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
