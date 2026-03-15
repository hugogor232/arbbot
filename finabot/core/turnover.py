from __future__ import annotations

import time
from dataclasses import dataclass

from finabot.config import FinabotSettings, SETTINGS
from finabot.models import MarketSpec


@dataclass
class AssetTurnover:
    asset: str
    current_market: MarketSpec | None
    predicted_next_slug: str | None
    next_market: MarketSpec | None


class MarketTurnoverEngine:
    def __init__(self, settings: FinabotSettings | None = None) -> None:
        self.settings = settings or SETTINGS

    def build_plan(self, markets: list[MarketSpec], now_ts: float | None = None) -> dict[str, AssetTurnover]:
        if now_ts is None:
            now_ts = time.time()

        markets_by_asset: dict[str, list[MarketSpec]] = {asset: [] for asset in self.settings.trade_assets}
        for market in markets:
            if market.asset in markets_by_asset:
                markets_by_asset[market.asset].append(market)

        plan: dict[str, AssetTurnover] = {}
        for asset in self.settings.trade_assets:
            ordered = sorted(markets_by_asset.get(asset, []), key=lambda market: (market.start_ts, market.end_ts, market.slug))
            current = self._select_current_market(ordered, now_ts)
            predicted_next_slug = self.predict_next_slug(current) if current is not None else None
            next_market = self._select_next_market(ordered, current, predicted_next_slug)
            plan[asset] = AssetTurnover(
                asset=asset,
                current_market=current,
                predicted_next_slug=predicted_next_slug,
                next_market=next_market,
            )
        return plan

    def subscription_markets(self, plan: dict[str, AssetTurnover]) -> list[MarketSpec]:
        subscribed: list[MarketSpec] = []
        seen: set[str] = set()
        for asset in self.settings.trade_assets:
            entry = plan.get(asset)
            if entry is None:
                continue
            for market in (entry.current_market, entry.next_market):
                if market is None or market.slug in seen:
                    continue
                subscribed.append(market)
                seen.add(market.slug)
        return subscribed

    @staticmethod
    def predict_next_slug(current_market: MarketSpec) -> str:
        return f"{current_market.asset.lower()}-updown-15m-{int(current_market.end_ts)}"

    @staticmethod
    def _select_current_market(markets: list[MarketSpec], now_ts: float) -> MarketSpec | None:
        active = [market for market in markets if market.start_ts <= now_ts < market.end_ts]
        if active:
            return min(active, key=lambda market: (market.end_ts, market.start_ts, market.slug))

        future = [market for market in markets if market.start_ts >= now_ts]
        if future:
            return min(future, key=lambda market: (market.start_ts, market.end_ts, market.slug))
        return None

    @staticmethod
    def _select_next_market(
        markets: list[MarketSpec],
        current_market: MarketSpec | None,
        predicted_next_slug: str | None,
    ) -> MarketSpec | None:
        if current_market is None:
            return markets[0] if markets else None

        if predicted_next_slug is not None:
            for market in markets:
                if market.slug == predicted_next_slug:
                    return market

        later = [market for market in markets if (market.start_ts, market.end_ts, market.slug) > (current_market.start_ts, current_market.end_ts, current_market.slug)]
        if later:
            return min(later, key=lambda market: (market.start_ts, market.end_ts, market.slug))
        return None