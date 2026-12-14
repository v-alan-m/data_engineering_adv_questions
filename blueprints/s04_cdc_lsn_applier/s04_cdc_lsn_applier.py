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
            deleted_count = self._conn.execute(f"""
                DELETE FROM {self._target_table} AS tgt
                USING stg_latest AS src
                WHERE tgt.loan_id = src.loan_id
                  AND src.op = 'd'
                  AND src.lsn > tgt.last_applied_lsn;
            """).fetchone()[0]

            # 2. Upsert creates/updates only if incoming LSN > existing target LSN
            upserted_count = self._conn.execute(f"""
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
            """).fetchone()[0]

            self._conn.execute("DROP TABLE stg_latest;")
            self._conn.execute("DROP TABLE stg_cdc;")
            self._conn.execute("COMMIT;")
            return {"upserted": upserted_count, "deleted": deleted_count}
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "IcebergStyleCdcApplier":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
