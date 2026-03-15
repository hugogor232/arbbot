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
    poly_user_ws_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/user"
    clob_api_url: str = "https://clob.polymarket.com"
    clob_chain_id: int = 137
    tag_15m: str = "102467"
    trade_assets: tuple[str, ...] = ("BTC", "ETH", "XRP", "SOL")

    pair_cost_threshold: float = 0.995
    min_price: float = 0.3
    max_price: float = 0.7
    no_new_quotes_first_s: int = 90
    no_new_quotes_last_s: int = 60

    max_worst_case_loss_usdc: float = 50.0
    max_positions_per_asset: int = 1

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

    # Live execution (P1)
    live_trading_enabled: bool = False
    polymarket_private_key: str = ""
    polymarket_signature_type: int = 0
    polymarket_funder_address: str = ""
    polymarket_api_key: str = ""
    polymarket_api_secret: str = ""
    polymarket_api_passphrase: str = ""
    execution_retry_max_attempts: int = 4
    execution_retry_base_delay_s: float = 0.25
    execution_retry_max_delay_s: float = 3.0
    execution_circuit_failures: int = 5
    execution_circuit_cooldown_s: float = 30.0
    execution_http_timeout_s: float = 10.0
    execution_idempotency_ttl_s: float = 120.0
    execution_fee_rate_default: float = 0.0175
    execution_fee_exponent_default: float = 1.0
    execution_maker_rebate_rate: float = 0.20

    def __post_init__(self) -> None:
        self.gamma_api_url = _get_env_str("FINABOT_GAMMA_API_URL", self.gamma_api_url)
        self.poly_ws_url = _get_env_str("FINABOT_POLY_WS_URL", self.poly_ws_url)
        self.poly_user_ws_url = _get_env_str("FINABOT_POLY_USER_WS_URL", self.poly_user_ws_url)
        self.clob_api_url = _get_env_str("FINABOT_CLOB_API_URL", self.clob_api_url)
        self.clob_chain_id = _get_env_int("FINABOT_CLOB_CHAIN_ID", self.clob_chain_id)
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

        self.live_trading_enabled = _get_env_str("FINABOT_LIVE_TRADING_ENABLED", "false").strip().lower() in {
            "1", "true", "yes", "on"
        }
        self.polymarket_private_key = _get_env_str("POLYMARKET_PRIVATE_KEY", self.polymarket_private_key)
        self.polymarket_signature_type = _get_env_int("POLYMARKET_SIGNATURE_TYPE", self.polymarket_signature_type)
        self.polymarket_funder_address = _get_env_str("POLYMARKET_FUNDER_ADDRESS", self.polymarket_funder_address)
        self.polymarket_api_key = _get_env_str("POLYMARKET_API_KEY", self.polymarket_api_key)
        self.polymarket_api_secret = _get_env_str("POLYMARKET_API_SECRET", self.polymarket_api_secret)
        self.polymarket_api_passphrase = _get_env_str("POLYMARKET_API_PASSPHRASE", self.polymarket_api_passphrase)
        self.execution_retry_max_attempts = _get_env_int("FINABOT_EXEC_RETRY_MAX_ATTEMPTS", self.execution_retry_max_attempts)
        self.execution_retry_base_delay_s = _get_env_float("FINABOT_EXEC_RETRY_BASE_DELAY_S", self.execution_retry_base_delay_s)
        self.execution_retry_max_delay_s = _get_env_float("FINABOT_EXEC_RETRY_MAX_DELAY_S", self.execution_retry_max_delay_s)
        self.execution_circuit_failures = _get_env_int("FINABOT_EXEC_CIRCUIT_FAILURES", self.execution_circuit_failures)
        self.execution_circuit_cooldown_s = _get_env_float("FINABOT_EXEC_CIRCUIT_COOLDOWN_S", self.execution_circuit_cooldown_s)
        self.execution_http_timeout_s = _get_env_float("FINABOT_EXEC_HTTP_TIMEOUT_S", self.execution_http_timeout_s)
        self.execution_idempotency_ttl_s = _get_env_float("FINABOT_EXEC_IDEMPOTENCY_TTL_S", self.execution_idempotency_ttl_s)
        self.execution_fee_rate_default = _get_env_float("FINABOT_EXEC_FEE_RATE_DEFAULT", self.execution_fee_rate_default)
        self.execution_fee_exponent_default = _get_env_float("FINABOT_EXEC_FEE_EXPONENT_DEFAULT", self.execution_fee_exponent_default)
        self.execution_maker_rebate_rate = _get_env_float("FINABOT_EXEC_MAKER_REBATE_RATE", self.execution_maker_rebate_rate)


SETTINGS = FinabotSettings()
