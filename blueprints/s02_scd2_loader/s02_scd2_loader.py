import hashlib
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Self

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
            inserted_count = self._conn.execute(f"""
                INSERT INTO {self._config.target_table}
                SELECT stg.*
                FROM stg_customers AS stg
                LEFT JOIN {self._config.target_table} AS tgt
                  ON tgt.user_id = stg.user_id
                 AND tgt.is_current = TRUE
                WHERE tgt.user_id IS NULL;
            """).fetchone()[0]

            self._conn.execute("DROP TABLE stg_customers;")
            self._conn.execute("COMMIT;")
            return inserted_count
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise

    def get_safe_watermark(self, last_committed_ts: datetime) -> datetime:
        return last_committed_ts - timedelta(minutes=self._config.lookback_minutes)

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
