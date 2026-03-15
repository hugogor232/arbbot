from __future__ import annotations

from finabot.config import SETTINGS
from finabot.core.turnover import MarketTurnoverEngine
from finabot.feeds.market_registry import MarketRegistry


def main() -> None:
    registry = MarketRegistry(settings=SETTINGS)
    markets = registry.refresh()
    turnover = MarketTurnoverEngine(settings=SETTINGS)
    plan = turnover.build_plan(markets)
    subscribed = turnover.subscription_markets(plan)

    print(f"[finabot] loaded_markets={len(markets)} trade_assets={SETTINGS.trade_assets}")
    for asset in SETTINGS.trade_assets:
        entry = plan[asset]
        current_slug = entry.current_market.slug if entry.current_market is not None else "-"
        next_slug = entry.next_market.slug if entry.next_market is not None else "-"
        print(
            f"[finabot] asset={asset} current_slug={current_slug} "
            f"predicted_next_slug={entry.predicted_next_slug or '-'} next_slug={next_slug}"
        )
    print(f"[finabot] subscribed_markets={len(subscribed)}")


if __name__ == "__main__":
    main()
