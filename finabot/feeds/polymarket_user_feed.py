from __future__ import annotations

import asyncio
import json
from typing import Iterable

import websockets

from finabot.config import FinabotSettings, SETTINGS


class PolymarketUserFeed:
    """Authenticated Polymarket user-channel feed (order/trade lifecycle)."""

    def __init__(self, settings: FinabotSettings | None = None) -> None:
        self.settings = settings or SETTINGS
        self._markets: tuple[str, ...] = ()
        self._ws: websockets.WebSocketClientProtocol | None = None
        self.total_messages: int = 0
        self._event_queue: asyncio.Queue[dict] | None = None

    @property
    def event_queue(self) -> asyncio.Queue[dict]:
        if self._event_queue is None:
            self._event_queue = asyncio.Queue(maxsize=5000)
        return self._event_queue

    def set_markets(self, condition_ids: Iterable[str]) -> None:
        self._markets = tuple(sorted({str(m).strip() for m in condition_ids if str(m).strip()}))

    async def run(self) -> None:
        while True:
            try:
                async with websockets.connect(
                    self.settings.poly_user_ws_url,
                    ping_interval=None,
                    max_size=2**20,
                ) as ws:
                    self._ws = ws
                    await self._subscribe_full()
                    ping_task = asyncio.create_task(self._ping_loop(ws))
                    try:
                        async for raw in ws:
                            self._handle_message(raw)
                    finally:
                        ping_task.cancel()
            except asyncio.CancelledError:
                return
            except Exception:
                await asyncio.sleep(2)
            finally:
                self._ws = None

    async def _subscribe_full(self) -> None:
        if self._ws is None:
            return
        auth = {
            "apiKey": self.settings.polymarket_api_key,
            "secret": self.settings.polymarket_api_secret,
            "passphrase": self.settings.polymarket_api_passphrase,
        }
        if not auth["apiKey"] or not auth["secret"] or not auth["passphrase"]:
            raise RuntimeError("POLYMARKET_API_KEY/SECRET/PASSPHRASE are required for user channel")

        await self._ws.send(
            json.dumps(
                {
                    "auth": auth,
                    "markets": list(self._markets),
                    "type": "user",
                }
            )
        )

    async def _ping_loop(self, ws: websockets.WebSocketClientProtocol) -> None:
        while True:
            await asyncio.sleep(max(1, self.settings.poly_ping_s))
            await ws.send("PING")

    def _handle_message(self, raw: str) -> None:
        if not raw or raw in {"PING", "PONG"}:
            return
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return

        self.total_messages += 1

        messages = payload if isinstance(payload, list) else [payload]
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            event_type = str(msg.get("event_type") or "")
            if event_type in {"order", "trade"}:
                try:
                    self.event_queue.put_nowait(msg)
                except asyncio.QueueFull:
                    pass
