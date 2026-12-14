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
