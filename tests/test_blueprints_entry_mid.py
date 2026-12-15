import json
from datetime import datetime
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from blueprints.s01_json_to_parquet.s01_json_to_parquet import (
    IngestionConfig,
    JsonToParquetConverter,
)
from blueprints.s02_scd2_loader.s02_scd2_loader import (
    DuckDbScd2CustomerLoader,
    Scd2Config,
)
from blueprints.s03_bounded_deduplicator.s03_bounded_deduplicator import (
    BoundedWindowDeduplicator,
    DeduplicationConfig,
)
from blueprints.s04_cdc_lsn_applier.s04_cdc_lsn_applier import (
    CdcEvent,
    IcebergStyleCdcApplier,
)
from blueprints.s06_contract_router.s06_contract_router import (
    ContractRouter,
    ShipmentEventContractV1,
)


def test_s01_json_to_parquet_atomic_and_idempotent(tmp_path: Path) -> None:
    raw_file = tmp_path / "raw.ndjson"
    raw_file.write_text(
        '{"user_id": 1, "page_url": "/home", "extra_ignored": true}\n'
        '{"user_id": 2, "page_url": "/checkout"}\n',
        encoding="utf-8",
    )
    schema = pa.schema([("user_id", pa.int64()), ("page_url", pa.string())])
    cfg = IngestionConfig(raw_file, tmp_path / "lake", "2026-12-14", "08")
    converter = JsonToParquetConverter(cfg, schema)
    out_path = converter.transform()
    assert out_path.exists()
    assert not out_path.with_suffix(".parquet.tmp").exists()
    table = pq.read_table(out_path)
    assert table.num_rows == 2

    empty_file = tmp_path / "empty.ndjson"
    empty_file.write_text("", encoding="utf-8")
    empty_cfg = IngestionConfig(empty_file, tmp_path / "lake", "2026-12-14", "09")
    empty_out = JsonToParquetConverter(empty_cfg, schema).transform()
    assert empty_out.exists()
    assert pq.read_table(empty_out).num_rows == 0

def test_s02_scd2_loader_expires_changed_rows_idempotently(tmp_path: Path) -> None:
    db_file = str(tmp_path / "scd2.duckdb")
    t1 = datetime(2026, 12, 14, 2, 0, 0)
    t2 = datetime(2026, 12, 15, 2, 0, 0)
    with DuckDbScd2CustomerLoader(Scd2Config(db_path=db_file)) as loader:
        assert loader.apply_batch([{"user_id": 101, "plan_tier": "Free", "country_code": "DK"}], t1) == 1
        assert loader.apply_batch([{"user_id": 101, "plan_tier": "Free", "country_code": "DK"}], t2) == 0
        assert loader.apply_batch([{"user_id": 101, "plan_tier": "Pro", "country_code": "DK"}], t2) == 1
    with duckdb.connect(db_file) as conn:
        rows = conn.execute("SELECT plan_tier, is_current FROM dim_customers ORDER BY valid_from").fetchall()
    assert rows == [("Free", False), ("Pro", True)]

def test_s03_bounded_deduplicator_routes_ultra_late_to_dlq(tmp_path: Path) -> None:
    parquet_in = tmp_path / "bronze.parquet"
    table = pa.table({
        "event_id": ["e1", "e1", "e_old"],
        "user_id": [1, 1, 2],
        "workout_id": ["w1", "w1", "w2"],
        "calories": [300.0, 300.0, 450.0],
        "event_ts": [
            datetime(2026, 12, 14, 10, 0),
            datetime(2026, 12, 14, 10, 0),
            datetime(2026, 12, 10, 8, 0),
        ],
        "ingested_ts": [
            datetime(2026, 12, 14, 10, 1),
            datetime(2026, 12, 14, 10, 5),
            datetime(2026, 12, 14, 10, 2),
        ],
    })
    pq.write_table(table, parquet_in)
    with BoundedWindowDeduplicator(DeduplicationConfig(db_path=str(tmp_path / "silver.duckdb"))) as dedup:
        stats = dedup.process_hourly_batch(str(parquet_in), datetime(2026, 12, 14, 11, 0))
    assert stats == {"inserted": 1, "dlq_routed": 1}

def test_s04_cdc_applier_respects_lsn_ordering_and_hard_deletes(tmp_path: Path) -> None:
    db_file = str(tmp_path / "cdc.duckdb")
    with IcebergStyleCdcApplier(db_file) as applier:
        first_stats = applier.apply_micro_batch([
            CdcEvent("LN-1", "A1", "APPROVED", 5000, "u", 200),
            CdcEvent("LN-1", "A1", "PENDING", 5000, "c", 100),
            CdcEvent("LN-2", "A2", "PENDING", 3000, "c", 150),
        ])
        assert first_stats == {"upserted": 2, "deleted": 0}
        delete_stats = applier.apply_micro_batch([CdcEvent("LN-2", "A2", "PENDING", 3000, "d", 250)])
        assert delete_stats == {"upserted": 0, "deleted": 1}
    with duckdb.connect(db_file) as conn:
        rows = conn.execute("SELECT loan_id, status, last_applied_lsn FROM fact_loan_applications").fetchall()
    assert rows == [("LN-1", "APPROVED", 200)]

def test_s06_contract_router_quarantines_breaking_types_without_halting() -> None:
    router = ContractRouter(ShipmentEventContractV1())
    valid_msg = json.dumps({"event_id": "1", "shipment_id": "S1", "postal_code": "2100", "weight_kg": 2.5, "new_opt": "ok"})
    bad_msg = json.dumps({"event_id": "2", "shipment_id": "S2", "postal_code": 2100, "weight_kg": 2.5})
    res = router.route_batch([valid_msg, bad_msg, "{broken_json"])
    assert len(res.valid_records) == 1
    assert len(res.quarantined) == 2
    assert "new_opt" in res.detected_new_optional_fields
