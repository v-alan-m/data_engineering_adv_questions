from datetime import UTC, datetime

from blueprints.s07_pane_feature_engine.s07_pane_feature_engine import (
    CardTransaction,
    UnifiedPaneFeatureEngine,
)
from blueprints.s08_crypto_shredder.s08_crypto_shredder import (
    CryptoShredderConfig,
    InMemoryPiiKeyVault,
    PiiCryptoTransformer,
)
from blueprints.s09_finops_governor.s09_finops_governor import (
    IcebergFinOpsGovernor,
    TableStorageStats,
)
from blueprints.s10_sovereign_wap_gate.s10_sovereign_wap_gate import (
    RegionalStationMetric,
    SovereignMeshWapGate,
)


def test_s07_pane_feature_engine_windows_and_eviction() -> None:
    engine = UnifiedPaneFeatureEngine()
    v1 = engine.process_event(CardTransaction("t1", "card_A", "m1", 1000, 10_000))
    v2 = engine.process_event(CardTransaction("t2", "card_A", "m2", 2500, 10_300))
    v3 = engine.process_event(CardTransaction("t3", "card_A", "m1", 500, 12_000))
    assert v1.tx_count_10m == 1
    assert v2.tx_count_10m == 2
    assert v2.sum_amount_1h_cents == 3500
    assert v2.distinct_merchants_24h == 2
    assert v3.tx_count_10m == 1
    assert v3.distinct_merchants_24h == 2

def test_s08_crypto_shredding_erases_pii_and_preserves_financials() -> None:
    vault = InMemoryPiiKeyVault()
    transformer = PiiCryptoTransformer(vault, CryptoShredderConfig())
    raw_order = {"order_id": "ORD-99", "email": "alice@example.dk", "country": "DK", "eur": 149.0}
    protected = transformer.protect_record("user_42", raw_order)
    assert protected["email"] != "alice@example.dk"
    assert transformer.reveal_record("user_42", protected)["email"] == "alice@example.dk"
    vault.crypto_shred("user_42")
    erased_view = transformer.reveal_record("user_42", protected)
    assert erased_view["email"] == "[GDPR_ERASED]"
    assert erased_view["eur"] == 149.0

def test_s09_finops_governor_blocks_full_scans_and_routes_mega_tenants() -> None:
    stats = TableStorageStats("fact_tenant_events", total_size_gb=18000.0, total_days=1095, bucket_count=16)
    governor = IcebergFinOpsGovernor(
        stats,
        clock=lambda: datetime(2026, 12, 14, tzinfo=UTC),
    )
    bad = governor.evaluate("SELECT * FROM fact_tenant_events", tenant_id=None, is_mega_tenant=False)
    assert bad.allowed is False
    unpruned = governor.evaluate("SELECT count(*) FROM fact_tenant_events", tenant_id=None, is_mega_tenant=False)
    assert unpruned.allowed is False
    good = governor.evaluate(
        "SELECT count(*) FROM fact_tenant_events WHERE tenant_id = 'acme' AND event_date >= '2026-12-08'",
        tenant_id="acme",
        is_mega_tenant=False,
    )
    assert good.allowed is True
    assert good.target_compute_pool == "SHARED_SMB_INTERACTIVE_POOL"
    assert good.estimated_scan_gb < 1.0

def test_s10_sovereign_wap_gate_enforces_k_anonymity_and_residency() -> None:
    gate = SovereignMeshWapGate(target_region="EU-NORTH", salt="nordic-salt-2026")
    rows = [
        RegionalStationMetric("EU-NORTH", "CPH-01", "2026-12-14T02:00Z", 120, 4500.0, 1800.0, "ECB-2026-12-14"),
        RegionalStationMetric("EU-NORTH", "RURAL-09", "2026-12-14T02:00Z", 12, 310.0, 124.0, "ECB-2026-12-14"),
    ]
    published, report = gate.sanitize_and_audit("audit_branch", rows)
    assert report.passed is True
    assert report.suppressed_low_k_rows == 1
    assert published[0].station_cluster_id.startswith("EU-NORTH-CL-")
    assert published[1].station_cluster_id == "EU-NORTH-SUPPRESSED-POOL"
    leak_rows = [RegionalStationMetric("US-EAST", "NYC-1", "2026-12-14T02:00Z", 200, 900.0, 400.0, "ECB-1")]
    blocked, fail_report = gate.sanitize_and_audit("audit_branch", leak_rows)
    assert fail_report.passed is False
    assert blocked == []

