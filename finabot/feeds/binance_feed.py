"""
Binance aggregated trade feed: tick-by-tick last price for BTC, ETH, XRP, SOL.

Uses the Binance combined stream API with @aggTrade channels — one message per
matched trade, giving us the traded price without transmitting the full order book.
Memory footprint: 4 floats + 4 timestamps.
"""
from __future__ import annotations

import asyncio
from collections import deque
import json
import time

import websockets

from finabot.config import FinabotSettings, SETTINGS

_ASSET_TO_SYMBOL: dict[str, str] = {
    "BTC": "btcusdt",
    "ETH": "ethusdt",
    "XRP": "xrpusdt",
    "SOL": "solusdt",
}
_STREAM_TO_ASSET: dict[str, str] = {
    f"{v}@aggTrade": k for k, v in _ASSET_TO_SYMBOL.items()
}

_WS_BASE = "wss://stream.binance.com:9443/stream"


class BinanceFeed:
    """Lightweight Binance WS feed: last trade price per asset, tick-by-tick."""

    def __init__(
        self,
        assets: tuple[str, ...] | None = None,
        settings: FinabotSettings | None = None,
    ) -> None:
        self.settings = settings or SETTINGS
        self._assets = assets or self.settings.trade_assets
        self._prices: dict[str, float] = {}
        self._price_ts: dict[str, float] = {}
        self._history: dict[str, deque[tuple[float, float]]] = {
            a: deque(maxlen=128) for a in self._assets
        }
        self.total_messages: int = 0

    # ── public API ────────────────────────────────────────────────────

    def get_price(self, asset: str) -> float | None:
        """Last traded price for this asset, or None if never received."""
        return self._prices.get(asset)

    def get_price_ts(self, asset: str) -> float:
        return self._price_ts.get(asset, 0.0)

    def is_fresh(self, asset: str, now_ts: float, max_age_s: float = 5.0) -> bool:
        ts = self._price_ts.get(asset, 0.0)
        return ts > 0 and (now_ts - ts) <= max_age_s

    def pct_change(self, asset: str, now_ts: float, window_s: float) -> float:
        """Return signed pct change over a lookback window (e.g. 0.25s, 1.0s)."""
        hist = self._history.get(asset)
        latest = self._prices.get(asset)
        if hist is None or latest is None or len(hist) == 0:
            return 0.0

        cutoff = now_ts - window_s
        baseline = None
        for ts, price in hist:
            if ts >= cutoff:
                baseline = price
                break
        if baseline is None:
            baseline = hist[0][1]
        if baseline <= 0:
            return 0.0
        return (latest - baseline) / baseline

    def prices_summary(self, now_ts: float) -> str:
        """One-line summary suitable for log output."""
        parts = []
        for asset in self._assets:
            price = self._prices.get(asset)
            if price is None:
                parts.append(f"{asset}=?")
            elif not self.is_fresh(asset, now_ts, max_age_s=10.0):
                parts.append(f"{asset}={price:.4f}(stale)")
            else:
                parts.append(f"{asset}={price:.4f}")
        return "  ".join(parts)

    # ── internals ─────────────────────────────────────────────────────

    def _build_url(self) -> str:
        streams = "/".join(
            f"{_ASSET_TO_SYMBOL[a]}@aggTrade"
            for a in self._assets
            if a in _ASSET_TO_SYMBOL
        )
        return f"{_WS_BASE}?streams={streams}"

    async def run(self) -> None:
        url = self._build_url()
        while True:
            try:
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=10,
                    max_size=2**18,
                ) as ws:
                    async for raw in ws:
                        self._handle(raw)
            except asyncio.CancelledError:
                return
            except Exception:
                await asyncio.sleep(2)

    def _handle(self, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except (json.JSONDecodeError, ValueError):
            return

        stream = str(msg.get("stream", ""))
        asset = _STREAM_TO_ASSET.get(stream)
        if asset is None:
            return

        data = msg.get("data", {})
        if not isinstance(data, dict) or data.get("e") != "aggTrade":
            return

        try:
            price = float(data["p"])
        except (KeyError, ValueError, TypeError):
            return

        now_ts = time.time()
        self._prices[asset] = price
        self._price_ts[asset] = now_ts
        hist = self._history.setdefault(asset, deque(maxlen=128))
        hist.append((now_ts, price))

        keep_cutoff = now_ts - 3.0
        while len(hist) > 1 and hist[0][0] < keep_cutoff:
            hist.popleft()

        self.total_messages += 1
