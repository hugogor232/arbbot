from __future__ import annotations

import os
from dataclasses import dataclass, field

from dotenv import load_dotenv

load_dotenv()


def _get_env_float(key: str, default: float) -> float:
    raw = os.getenv(key)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _get_env_int(key: str, default: int) -> int:
    raw = os.getenv(key)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _get_env_str(key: str, default: str) -> str:
    raw = os.getenv(key)
    return raw if raw is not None else default


@dataclass
class FinabotSettings:
    gamma_api_url: str = "https://gamma-api.polymarket.com"
    poly_ws_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    tag_15m: str = "102467"
    trade_assets: tuple[str, ...] = ("BTC", "ETH", "XRP", "SOL")

    pair_cost_threshold: float = 0.995
    min_price: float = 0.3
    max_price: float = 0.7
    no_new_quotes_first_s: int = 90
    no_new_quotes_last_s: int = 60

    max_worst_case_loss_usdc: float = 50.0
    max_positions_per_asset: int = 3

    # Execution lifecycle
    min_resting_s: float = 2.0
    cancel_latency_s: float = 0.4
    repost_cooldown_s: float = 5.0
    max_price_drift_ticks: int = 2

    binance_shock_250ms: float = 0.0020
    binance_shock_1s: float = 0.0040
    binance_shock_cooldown_s: float = 5.0

    market_refresh_s: int = 10
    poly_ping_s: int = 10
    stale_book_s: int = 7

    def __post_init__(self) -> None:
        self.gamma_api_url = _get_env_str("FINABOT_GAMMA_API_URL", self.gamma_api_url)
        self.poly_ws_url = _get_env_str("FINABOT_POLY_WS_URL", self.poly_ws_url)
        self.tag_15m = _get_env_str("FINABOT_TAG_15M", self.tag_15m)

        assets_raw = _get_env_str("FINABOT_TRADE_ASSETS", ",".join(self.trade_assets))
        assets = tuple(token.strip().upper() for token in assets_raw.split(",") if token.strip())
        if assets:
            self.trade_assets = assets

        self.pair_cost_threshold = _get_env_float("FINABOT_PAIR_COST_THRESHOLD", self.pair_cost_threshold)
        self.min_price = _get_env_float("FINABOT_MIN_PRICE", self.min_price)
        self.max_price = _get_env_float("FINABOT_MAX_PRICE", self.max_price)
        self.no_new_quotes_first_s = _get_env_int("FINABOT_NO_NEW_QUOTES_FIRST_S", self.no_new_quotes_first_s)
        self.no_new_quotes_last_s = _get_env_int("FINABOT_NO_NEW_QUOTES_LAST_S", self.no_new_quotes_last_s)
        self.max_worst_case_loss_usdc = _get_env_float("FINABOT_MAX_WORST_CASE_LOSS_USDC", self.max_worst_case_loss_usdc)
        self.max_positions_per_asset = _get_env_int("FINABOT_MAX_POSITIONS_PER_ASSET", self.max_positions_per_asset)
        self.min_resting_s = _get_env_float("FINABOT_MIN_RESTING_S", self.min_resting_s)
        self.cancel_latency_s = _get_env_float("FINABOT_CANCEL_LATENCY_S", self.cancel_latency_s)
        self.repost_cooldown_s = _get_env_float("FINABOT_REPOST_COOLDOWN_S", self.repost_cooldown_s)
        self.max_price_drift_ticks = _get_env_int("FINABOT_MAX_PRICE_DRIFT_TICKS", self.max_price_drift_ticks)
        self.binance_shock_250ms = _get_env_float("FINABOT_BINANCE_SHOCK_250MS", self.binance_shock_250ms)
        self.binance_shock_1s = _get_env_float("FINABOT_BINANCE_SHOCK_1S", self.binance_shock_1s)
        self.binance_shock_cooldown_s = _get_env_float("FINABOT_BINANCE_SHOCK_COOLDOWN_S", self.binance_shock_cooldown_s)
        self.market_refresh_s = _get_env_int("FINABOT_MARKET_REFRESH_S", self.market_refresh_s)
        self.poly_ping_s = _get_env_int("FINABOT_POLY_PING_S", self.poly_ping_s)
        self.stale_book_s = _get_env_int("FINABOT_STALE_BOOK_S", self.stale_book_s)


SETTINGS = FinabotSettings()
