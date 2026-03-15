from __future__ import annotations

from dataclasses import dataclass


@dataclass
class MarketSpec:
    asset: str
    slug: str
    condition_id: str
    yes_token_id: str
    no_token_id: str
    start_ts: float
    end_ts: float
    tick_size: float
    min_order_size: float
    fees_enabled: bool
    accepting_orders: bool


@dataclass
class OrderBookState:
    token_id: str
    bid: float = 0.0
    ask: float = 0.0
    bid_levels: tuple[tuple[float, float], ...] = ()
    ask_levels: tuple[tuple[float, float], ...] = ()
    bid_depth_shares: float = 0.0
    ask_depth_shares: float = 0.0
    tick_size: float = 0.01
    local_ts: float = 0.0

    @property
    def mid(self) -> float:
        if self.bid > 0 and self.ask > 0:
            return (self.bid + self.ask) / 2
        return 0.0

    @property
    def spread(self) -> float:
        if self.bid <= 0 or self.ask <= 0:
            return 1.0
        return max(self.ask - self.bid, 0.0)
