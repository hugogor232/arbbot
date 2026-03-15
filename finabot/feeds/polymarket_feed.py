from __future__ import annotations

import asyncio
import json
import time
from typing import Iterable

import websockets

from finabot.config import FinabotSettings, SETTINGS
from finabot.models import MarketSpec, OrderBookState


def _now_ts() -> float:
    return time.time()


class PolymarketFeed:
    def __init__(self, settings: FinabotSettings | None = None) -> None:
        self.settings = settings or SETTINGS
        self.books: dict[str, OrderBookState] = {}
        self._bids: dict[str, dict[float, float]] = {}
        self._asks: dict[str, dict[float, float]] = {}
        self._token_to_market: dict[str, str] = {}
        self._last_subscribed_token_ids: tuple[str, ...] = ()

        self._ws: websockets.WebSocketClientProtocol | None = None

        self.total_messages: int = 0
        self.last_message_ts: float = 0.0
        self._update_event: asyncio.Event | None = None
        self._event_queue: asyncio.Queue[int] | None = None

    @property
    def update_event(self) -> asyncio.Event:
        # Lazily created so it always belongs to the running event loop (Python 3.9 safe).
        if self._update_event is None:
            self._update_event = asyncio.Event()
        return self._update_event

    @property
    def event_queue(self) -> asyncio.Queue[int]:
        if self._event_queue is None:
            self._event_queue = asyncio.Queue(maxsize=5000)
        return self._event_queue

    def set_markets(self, markets: Iterable[MarketSpec]) -> None:
        token_to_market: dict[str, str] = {}
        for market in markets:
            token_to_market[market.yes_token_id] = market.slug
            token_to_market[market.no_token_id] = market.slug
            for token_id in (market.yes_token_id, market.no_token_id):
                if token_id not in self.books:
                    self.books[token_id] = OrderBookState(token_id=token_id, tick_size=market.tick_size)
                    self._bids[token_id] = {}
                    self._asks[token_id] = {}
                else:
                    self.books[token_id].tick_size = market.tick_size

        stale = [token_id for token_id in list(self.books.keys()) if token_id not in token_to_market]
        for token_id in stale:
            self.books.pop(token_id, None)
            self._bids.pop(token_id, None)
            self._asks.pop(token_id, None)

        self._token_to_market = token_to_market

        token_ids = tuple(sorted(token_to_market.keys()))
        if token_ids != self._last_subscribed_token_ids:
            self._last_subscribed_token_ids = token_ids
            ws = self._ws
            if ws is not None:
                try:
                    loop = asyncio.get_running_loop()
                    loop.create_task(self._subscribe_full())
                except RuntimeError:
                    pass

    def get_book(self, token_id: str) -> OrderBookState | None:
        return self.books.get(token_id)

    async def run(self) -> None:
        while True:
            try:
                async with websockets.connect(self.settings.poly_ws_url, ping_interval=None, max_size=2**20) as ws:
                    self._ws = ws
                    await self._subscribe_full()
                    ping_task = asyncio.create_task(self._ping_loop(ws))
                    try:
                        async for raw in ws:
                            self._handle_message(raw)
                    finally:
                        ping_task.cancel()
            except Exception:
                await asyncio.sleep(2)
            finally:
                self._ws = None

    async def _subscribe_full(self) -> None:
        if self._ws is None:
            return
        assets_ids = list(self._token_to_market.keys())
        if not assets_ids:
            return
        await self._ws.send(
            json.dumps(
                {
                    "assets_ids": assets_ids,
                    "type": "market",
                    "custom_feature_enabled": True,
                }
            )
        )

    async def _ping_loop(self, ws: websockets.WebSocketClientProtocol) -> None:
        while True:
            await asyncio.sleep(max(1, self.settings.poly_ping_s))
            await ws.send("PING")

    def _handle_message(self, raw: str) -> None:
        if not raw or raw in {"PONG", "PING"}:
            return
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return

        self.total_messages += 1
        self.last_message_ts = _now_ts()
        self.update_event.set()
        try:
            self.event_queue.put_nowait(self.total_messages)
        except asyncio.QueueFull:
            pass

        messages = payload if isinstance(payload, list) else [payload]
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            event_type = str(msg.get("event_type") or "")
            if event_type == "book":
                self._handle_book(msg)
            elif event_type == "price_change":
                self._handle_price_change(msg)
            elif event_type == "best_bid_ask":
                self._handle_best_bid_ask(msg)
            elif event_type == "tick_size_change":
                self._handle_tick_size_change(msg)

    def _handle_book(self, msg: dict) -> None:
        token_id = str(msg.get("asset_id") or "")
        if not token_id:
            return

        bids: dict[float, float] = {}
        for row in msg.get("bids", []):
            try:
                price = float(row.get("price", 0.0))
                size = float(row.get("size", 0.0))
            except Exception:
                continue
            if size > 0:
                bids[price] = size

        asks: dict[float, float] = {}
        for row in msg.get("asks", []):
            try:
                price = float(row.get("price", 0.0))
                size = float(row.get("size", 0.0))
            except Exception:
                continue
            if size > 0:
                asks[price] = size

        self._bids[token_id] = bids
        self._asks[token_id] = asks
        self._refresh_snapshot(token_id)

    def _handle_price_change(self, msg: dict) -> None:
        for change in msg.get("price_changes", []):
            token_id = str(change.get("asset_id") or "")
            if not token_id:
                continue
            try:
                price = float(change.get("price", 0.0))
                size = float(change.get("size", 0.0))
            except Exception:
                continue
            side = str(change.get("side") or "").upper()
            book_side = self._bids.setdefault(token_id, {}) if side == "BUY" else self._asks.setdefault(token_id, {})
            if size <= 0:
                book_side.pop(price, None)
            else:
                book_side[price] = size
            self._refresh_snapshot(token_id)

    def _handle_best_bid_ask(self, msg: dict) -> None:
        token_id = str(msg.get("asset_id") or "")
        if not token_id:
            return
        book = self.books.setdefault(token_id, OrderBookState(token_id=token_id))
        try:
            book.bid = float(msg.get("best_bid", 0.0))
            book.ask = float(msg.get("best_ask", 0.0))
        except Exception:
            return
        book.local_ts = _now_ts()

    def _handle_tick_size_change(self, msg: dict) -> None:
        token_id = str(msg.get("asset_id") or "")
        if not token_id:
            return
        book = self.books.setdefault(token_id, OrderBookState(token_id=token_id))
        try:
            book.tick_size = float(msg.get("new_tick_size", book.tick_size))
        except Exception:
            return
        book.local_ts = _now_ts()

    def _refresh_snapshot(self, token_id: str) -> None:
        bids = {price: size for price, size in self._bids.get(token_id, {}).items() if size > 0}
        asks = {price: size for price, size in self._asks.get(token_id, {}).items() if size > 0}
        self._bids[token_id] = bids
        self._asks[token_id] = asks

        book = self.books.setdefault(token_id, OrderBookState(token_id=token_id))
        book.bid_levels = tuple(sorted(bids.items(), key=lambda row: row[0], reverse=True))
        book.ask_levels = tuple(sorted(asks.items(), key=lambda row: row[0]))
        book.bid = book.bid_levels[0][0] if book.bid_levels else 0.0
        book.ask = book.ask_levels[0][0] if book.ask_levels else 0.0
        book.bid_depth_shares = sum(size for _, size in book.bid_levels)
        book.ask_depth_shares = sum(size for _, size in book.ask_levels)
        book.local_ts = _now_ts()
