from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
import re

@dataclass(frozen=True)
class TableStorageStats:
    table_name: str
    total_size_gb: float
    total_days: int
    bucket_count: int
    row_group_pruning_factor: float = 0.85

@dataclass(frozen=True)
class QueryAuditDecision:
    allowed: bool
    target_compute_pool: str
    estimated_scan_gb: float
    rejection_reason: str | None = None

class QueryCostPolicy(ABC):
    @abstractmethod
    def evaluate(self, sql: str, tenant_id: str | None, is_mega_tenant: bool) -> QueryAuditDecision:
        pass

class IcebergFinOpsGovernor(QueryCostPolicy):
    """Pre-execution FinOps query governor that estimates Iceberg pruning savings."""

    INTERACTIVE_SCAN_LIMIT_GB = 50.0
    BATCH_SCAN_LIMIT_GB = 500.0

    def __init__(
        self,
        stats: TableStorageStats,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._stats = stats
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def _extract_date_range_days(self, sql: str) -> int:
        matches = re.findall(r"event_date\s*(?:>=|BETWEEN)\s*'(\d{4}-\d{2}-\d{2})'", sql, re.IGNORECASE)
        if not matches:
            return self._stats.total_days
        try:
            start_dt = datetime.strptime(matches[0], "%Y-%m-%d").replace(tzinfo=timezone.utc)
            delta_days = max(1, (self._clock() - start_dt).days)
            return min(delta_days, self._stats.total_days)
        except ValueError:
            return self._stats.total_days

    def _estimate_scan_gb(self, sql: str, tenant_id: str | None) -> float:
        scanned_days = self._extract_date_range_days(sql)
        date_fraction = scanned_days / max(1, self._stats.total_days)
        base_scan = self._stats.total_size_gb * date_fraction
        if tenant_id:
            bucket_fraction = 1.0 / max(1, self._stats.bucket_count)
            row_group_survivor_ratio = 1.0 - self._stats.row_group_pruning_factor
            return round(base_scan * bucket_fraction * row_group_survivor_ratio, 4)
        return round(base_scan, 4)

    def evaluate(self, sql: str, tenant_id: str | None, is_mega_tenant: bool) -> QueryAuditDecision:
        normalized_sql = sql.strip()
        has_bypass = "BYPASS_COST_GOVERNOR" in normalized_sql
        est_scan_gb = self._estimate_scan_gb(normalized_sql, tenant_id)
        if "SELECT *" in normalized_sql.upper() and not has_bypass:
            return QueryAuditDecision(
                allowed=False,
                target_compute_pool="NONE",
                estimated_scan_gb=est_scan_gb,
                rejection_reason="SELECT * is prohibited on columnar Iceberg tables; specify explicit columns.",
            )
        if is_mega_tenant:
            if est_scan_gb > self.BATCH_SCAN_LIMIT_GB and not has_bypass:
                return QueryAuditDecision(
                    allowed=False,
                    target_compute_pool="DEDICATED_MEGA_TENANT_POOL",
                    estimated_scan_gb=est_scan_gb,
                    rejection_reason=f"Estimated scan {est_scan_gb} GB exceeds mega-tenant ceiling ({self.BATCH_SCAN_LIMIT_GB} GB).",
                )
            return QueryAuditDecision(
                allowed=True,
                target_compute_pool="DEDICATED_MEGA_TENANT_POOL",
                estimated_scan_gb=est_scan_gb,
            )
        if est_scan_gb > self.INTERACTIVE_SCAN_LIMIT_GB and not has_bypass:
            return QueryAuditDecision(
                allowed=False,
                target_compute_pool="SHARED_SMB_INTERACTIVE_POOL",
                estimated_scan_gb=est_scan_gb,
                rejection_reason=(
                    f"Estimated scan {est_scan_gb} GB exceeds interactive SLA budget ({self.INTERACTIVE_SCAN_LIMIT_GB} GB). "
                    "Add tenant_id and event_date filters."
                ),
            )
        return QueryAuditDecision(
            allowed=True,
            target_compute_pool="SHARED_SMB_INTERACTIVE_POOL",
            estimated_scan_gb=est_scan_gb,
        )
