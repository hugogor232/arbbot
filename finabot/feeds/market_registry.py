from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import requests

from finabot.config import FinabotSettings, SETTINGS
from finabot.models import MarketSpec


class MarketRegistry:
    def __init__(self, settings: FinabotSettings | None = None) -> None:
        self.settings = settings or SETTINGS
        self._markets: dict[str, MarketSpec] = {}

    @property
    def markets(self) -> list[MarketSpec]:
        return list(self._markets.values())

    def refresh(self) -> list[MarketSpec]:
        response = requests.get(
            f"{self.settings.gamma_api_url}/markets",
            params={
                "active": "true",
                "closed": "false",
                "tag_id": self.settings.tag_15m,
                "limit": 500,
            },
            timeout=20,
        )
        response.raise_for_status()

        parsed: dict[str, MarketSpec] = {}
        for raw in response.json():
            market = self._parse_market(raw)
            if market is None:
                continue
            parsed[market.slug] = market

        self._markets = dict(sorted(parsed.items(), key=lambda kv: kv[1].end_ts))
        return self.markets

    def _parse_market(self, raw: dict[str, Any]) -> MarketSpec | None:
        question = str(raw.get("question") or raw.get("title") or "")
        slug = str(raw.get("slug") or "")

        if not self._is_supported_market_type(question, slug):
            return None

        asset = self._extract_asset(raw, question, slug)
        if asset is None:
            return None

        condition_id = str(raw.get("conditionId") or raw.get("condition_id") or "")
        if not slug or not condition_id:
            return None

        token_ids = raw.get("clobTokenIds") or raw.get("clob_token_ids") or []
        if isinstance(token_ids, str):
            try:
                token_ids = json.loads(token_ids)
            except Exception:
                return None
        if not isinstance(token_ids, list) or len(token_ids) < 2:
            return None

        outcomes = raw.get("outcomes") or []
        if isinstance(outcomes, str):
            try:
                outcomes = json.loads(outcomes)
            except Exception:
                outcomes = []

        yes_token_id, no_token_id = self._map_yes_no_token_ids(token_ids, outcomes)
        if not yes_token_id or not no_token_id:
            return None

        start_ts = self._parse_ts(raw.get("eventStartTime") or raw.get("startTime") or raw.get("startDate"))
        end_ts = self._parse_ts(raw.get("endDate"))
        if end_ts <= 0:
            return None
        if not self._is_15m_window(start_ts, end_ts, slug):
            return None

        tick_size = float(raw.get("orderPriceMinTickSize") or raw.get("minimum_tick_size") or 0.01)
        min_order_size = float(raw.get("orderMinSize") or raw.get("min_order_size") or 5.0)
        fees_enabled = bool(raw.get("feesEnabled") or raw.get("fees_enabled") or False)
        accepting_orders = bool(raw.get("acceptingOrders") or raw.get("ready") or False)

        return MarketSpec(
            asset=asset,
            slug=slug,
            condition_id=condition_id,
            yes_token_id=str(yes_token_id),
            no_token_id=str(no_token_id),
            start_ts=start_ts,
            end_ts=end_ts,
            tick_size=tick_size,
            min_order_size=min_order_size,
            fees_enabled=fees_enabled,
            accepting_orders=accepting_orders,
        )

    def _extract_asset(self, raw: dict[str, Any], question: str, slug: str) -> str | None:
        upper_question = question.upper()
        alias_map = {
            "BTC": ("BTC", "BITCOIN"),
            "ETH": ("ETH", "ETHEREUM"),
            "SOL": ("SOL", "SOLANA"),
            "XRP": ("XRP",),
            "BNB": ("BNB",),
            "DOGE": ("DOGE", "DOGECOIN"),
            "HYPE": ("HYPE", "HYPERLIQUID"),
        }

        for token, aliases in alias_map.items():
            if any(alias in upper_question for alias in aliases):
                return token

        if self._has_chainlink_resolution_source(raw):
            slug_prefix = self._slug_prefix(slug)
            if slug_prefix:
                return slug_prefix.upper()

        return None

    @staticmethod
    def _has_chainlink_resolution_source(raw: dict[str, Any]) -> bool:
        direct = str(raw.get("resolutionSource") or "")
        if "data.chain.link/streams/" in direct:
            return True

        events = raw.get("events") or []
        if isinstance(events, list):
            for event in events:
                if not isinstance(event, dict):
                    continue
                resolution_source = str(event.get("resolutionSource") or "")
                if "data.chain.link/streams/" in resolution_source:
                    return True
        return False

    @staticmethod
    def _slug_prefix(slug: str) -> str:
        prefix = slug.split("-updown-15m", 1)[0].strip().lower()
        if prefix and prefix.replace("-", "").isalnum():
            return prefix.replace("-", "")
        return ""

    @staticmethod
    def _is_supported_market_type(question: str, slug: str) -> bool:
        q = question.upper()
        s = slug.lower()
        if "UP OR DOWN" not in q:
            return False
        if "updown-15m" not in s:
            return False
        return True

    @staticmethod
    def _is_15m_window(start_ts: float, end_ts: float, slug: str) -> bool:
        if start_ts > 0 and end_ts > 0:
            duration = end_ts - start_ts
            if 840 <= duration <= 960:
                return True
        return "updown-15m" in slug.lower()

    @staticmethod
    def _map_yes_no_token_ids(token_ids: list[Any], outcomes: list[Any]) -> tuple[str, str]:
        if len(token_ids) < 2:
            return "", ""
        normalized = [str(item).strip().lower() for item in outcomes]
        if len(normalized) >= 2:
            if normalized[0] in {"yes", "up"}:
                return str(token_ids[0]), str(token_ids[1])
            if normalized[1] in {"yes", "up"}:
                return str(token_ids[1]), str(token_ids[0])
        return str(token_ids[0]), str(token_ids[1])

    @staticmethod
    def _parse_ts(value: Any) -> float:
        if value is None:
            return 0.0
        raw = str(value)
        if not raw:
            return 0.0
        try:
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
        except Exception:
            return 0.0
