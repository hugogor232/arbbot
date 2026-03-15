from __future__ import annotations

from dataclasses import dataclass

from finabot.config import FinabotSettings, SETTINGS
from finabot.models import OrderBookState


@dataclass
class EligibilityResult:
    eligible: bool
    yes_bid: float
    no_bid: float
    pair_cost: float
    # "ok" | "no_bid" | "price_too_low" | "price_too_high" | "pair_cost_too_high" | "stale_book"
    reason: str


class EligibilityEngine:
    def __init__(self, settings: FinabotSettings | None = None) -> None:
        self.settings = settings or SETTINGS

    def check(
        self,
        yes_book: OrderBookState,
        no_book: OrderBookState,
        now_ts: float | None = None,
    ) -> EligibilityResult:
        yes_bid = yes_book.bid
        no_bid = no_book.bid
        pair_cost = yes_bid + no_bid

        if yes_bid <= 0 or no_bid <= 0:
            return EligibilityResult(False, yes_bid, no_bid, pair_cost, "no_bid")

        if yes_bid < self.settings.min_price or no_bid < self.settings.min_price:
            return EligibilityResult(False, yes_bid, no_bid, pair_cost, "price_too_low")

        if yes_bid > self.settings.max_price or no_bid > self.settings.max_price:
            return EligibilityResult(False, yes_bid, no_bid, pair_cost, "price_too_high")

        if pair_cost > self.settings.pair_cost_threshold:
            return EligibilityResult(False, yes_bid, no_bid, pair_cost, "pair_cost_too_high")

        if now_ts is not None:
            stale_s = self.settings.stale_book_s
            if yes_book.local_ts > 0 and now_ts - yes_book.local_ts > stale_s:
                return EligibilityResult(False, yes_bid, no_bid, pair_cost, "stale_book")
            if no_book.local_ts > 0 and now_ts - no_book.local_ts > stale_s:
                return EligibilityResult(False, yes_bid, no_bid, pair_cost, "stale_book")

        return EligibilityResult(True, yes_bid, no_bid, pair_cost, "ok")
