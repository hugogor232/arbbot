from __future__ import annotations

import asyncio
from dataclasses import dataclass
import random
import time
from typing import Any

from finabot.config import FinabotSettings, SETTINGS
from finabot.execution.live_pnl import LivePnlLedger, LivePnlSnapshot


@dataclass
class LiveOrderRequest:
    token_id: str
    side: str
    price: float
    size: float
    tick_size: str = "0.01"
    neg_risk: bool = False
    order_type: str = "GTC"


@dataclass
class LiveOrderResult:
    ok: bool
    order_id: str = ""
    status: str = ""
    error: str = ""
    attempts: int = 0
    raw: dict[str, Any] | None = None


@dataclass
class LiveOrderState:
    order_id: str
    token_id: str
    side: str
    price: float
    size: float
    status: str
    size_matched: float = 0.0
    created_ts: float = 0.0
    updated_ts: float = 0.0


@dataclass
class IdempotencyRecord:
    key: str
    result: LiveOrderResult
    created_ts: float


class CircuitBreakerOpen(Exception):
    pass


class CircuitBreaker:
    def __init__(self, failures_threshold: int, cooldown_s: float) -> None:
        self.failures_threshold = max(1, failures_threshold)
        self.cooldown_s = max(1.0, cooldown_s)
        self.consecutive_failures = 0
        self.opened_at = 0.0

    def guard(self) -> None:
        if self.opened_at <= 0:
            return
        if time.time() - self.opened_at < self.cooldown_s:
            raise CircuitBreakerOpen("execution circuit breaker is open")
        self.opened_at = 0.0
        self.consecutive_failures = 0

    def on_success(self) -> None:
        self.consecutive_failures = 0
        self.opened_at = 0.0

    def on_failure(self) -> None:
        self.consecutive_failures += 1
        if self.consecutive_failures >= self.failures_threshold:
            self.opened_at = time.time()


class LiveClobExecutor:
    """
    P1 live execution layer:
      - signed CLOB client init (L1/L2)
      - create/cancel/replace
      - local real-order state cache
      - idempotency cache
      - retry/backoff for transient failures
      - circuit breaker
    """

    def __init__(
        self,
        settings: FinabotSettings | None = None,
        client: Any | None = None,
    ) -> None:
        self.settings = settings or SETTINGS
        self._client = client

        self._orders: dict[str, LiveOrderState] = {}
        self._idem: dict[str, IdempotencyRecord] = {}
        self._pnl = LivePnlLedger(settings=self.settings)

        self._breaker = CircuitBreaker(
            failures_threshold=self.settings.execution_circuit_failures,
            cooldown_s=self.settings.execution_circuit_cooldown_s,
        )

    # ── public API ─────────────────────────────────────────────────────

    async def initialize(self) -> None:
        if self._client is not None:
            return
        self._client = await asyncio.to_thread(self._build_client)

    async def place_order(self, request: LiveOrderRequest, idempotency_key: str) -> LiveOrderResult:
        cached = self._get_idempotent(idempotency_key)
        if cached is not None:
            return cached

        await self.initialize()
        attempts = 0
        last_error = ""

        for attempt in range(1, max(1, self.settings.execution_retry_max_attempts) + 1):
            attempts = attempt
            try:
                self._breaker.guard()
                response = await asyncio.to_thread(self._call_create, request)
                result = self._parse_order_result(response, attempts)
                if result.ok:
                    self._breaker.on_success()
                    self._remember_order(result.order_id, request, result.status)
                    self._set_idempotent(idempotency_key, result)
                    return result
                last_error = result.error or "create order failed"
                self._breaker.on_failure()
                if attempt < self.settings.execution_retry_max_attempts and self._is_transient_error(last_error):
                    await self._sleep_backoff(attempt)
                    continue
                self._set_idempotent(idempotency_key, result)
                return result
            except CircuitBreakerOpen as exc:
                result = LiveOrderResult(
                    ok=False,
                    error=str(exc),
                    attempts=attempts,
                )
                self._set_idempotent(idempotency_key, result)
                return result
            except Exception as exc:  # noqa: BLE001
                last_error = str(exc)
                self._breaker.on_failure()
                if attempt < self.settings.execution_retry_max_attempts and self._is_transient_error(last_error):
                    await self._sleep_backoff(attempt)
                    continue
                break

        result = LiveOrderResult(ok=False, error=last_error or "unknown placement error", attempts=attempts)
        self._set_idempotent(idempotency_key, result)
        return result

    async def cancel_order(self, order_id: str, idempotency_key: str) -> LiveOrderResult:
        cached = self._get_idempotent(idempotency_key)
        if cached is not None:
            return cached

        await self.initialize()
        attempts = 0
        last_error = ""
        for attempt in range(1, max(1, self.settings.execution_retry_max_attempts) + 1):
            attempts = attempt
            try:
                self._breaker.guard()
                response = await asyncio.to_thread(self._call_cancel, order_id)
                ok = self._extract_cancel_ok(response)
                if ok:
                    self._breaker.on_success()
                    state = self._orders.get(order_id)
                    if state is not None:
                        state.status = "CANCELLED"
                        state.updated_ts = time.time()
                    result = LiveOrderResult(ok=True, order_id=order_id, status="CANCELLED", attempts=attempts, raw=_as_dict(response))
                    self._set_idempotent(idempotency_key, result)
                    return result

                last_error = _extract_error(response) or "cancel order failed"
                self._breaker.on_failure()
                if attempt < self.settings.execution_retry_max_attempts and self._is_transient_error(last_error):
                    await self._sleep_backoff(attempt)
                    continue
                break
            except CircuitBreakerOpen as exc:
                result = LiveOrderResult(ok=False, order_id=order_id, error=str(exc), attempts=attempts)
                self._set_idempotent(idempotency_key, result)
                return result
            except Exception as exc:  # noqa: BLE001
                last_error = str(exc)
                self._breaker.on_failure()
                if attempt < self.settings.execution_retry_max_attempts and self._is_transient_error(last_error):
                    await self._sleep_backoff(attempt)
                    continue
                break

        result = LiveOrderResult(ok=False, order_id=order_id, error=last_error or "unknown cancel error", attempts=attempts)
        self._set_idempotent(idempotency_key, result)
        return result

    async def replace_order(
        self,
        old_order_id: str,
        new_request: LiveOrderRequest,
        idempotency_key: str,
    ) -> LiveOrderResult:
        cached = self._get_idempotent(idempotency_key)
        if cached is not None:
            return cached

        cancel_res = await self.cancel_order(old_order_id, f"{idempotency_key}:cancel")
        if not cancel_res.ok:
            result = LiveOrderResult(
                ok=False,
                order_id=old_order_id,
                error=f"replace failed at cancel stage: {cancel_res.error}",
                attempts=cancel_res.attempts,
            )
            self._set_idempotent(idempotency_key, result)
            return result

        place_res = await self.place_order(new_request, f"{idempotency_key}:place")
        self._set_idempotent(idempotency_key, place_res)
        return place_res

    async def sync_open_orders(self) -> list[LiveOrderState]:
        await self.initialize()
        response = await asyncio.to_thread(self._call_get_open_orders)
        rows = response if isinstance(response, list) else []
        now_ts = time.time()

        synced: list[LiveOrderState] = []
        for row in rows:
            raw = _as_dict(row)
            order_id = str(raw.get("id") or raw.get("order_id") or "")
            if not order_id:
                continue
            state = LiveOrderState(
                order_id=order_id,
                token_id=str(raw.get("asset_id") or raw.get("tokenID") or raw.get("token_id") or ""),
                side=str(raw.get("side") or ""),
                price=float(raw.get("price") or 0.0),
                size=float(raw.get("size") or raw.get("original_size") or 0.0),
                status=str(raw.get("status") or raw.get("type") or "OPEN"),
                size_matched=float(raw.get("size_matched") or 0.0),
                created_ts=now_ts,
                updated_ts=now_ts,
            )
            self._orders[order_id] = state
            synced.append(state)
        return synced

    def handle_user_event(self, msg: dict[str, Any]) -> None:
        event_type = str(msg.get("event_type") or "").lower()
        if event_type == "order":
            self._handle_user_order_event(msg)
        elif event_type == "trade":
            self._handle_user_trade_event(msg)

    def snapshot_orders(self) -> list[LiveOrderState]:
        return list(self._orders.values())

    def update_mark_price(self, token_id: str, mark_price: float) -> None:
        self._pnl.update_mark(token_id, mark_price)

    def pnl_snapshot(self) -> LivePnlSnapshot:
        return self._pnl.snapshot()

    # ── user-event handling ────────────────────────────────────────────

    def _handle_user_order_event(self, msg: dict[str, Any]) -> None:
        order_id = str(msg.get("id") or msg.get("order_id") or "")
        if not order_id:
            return
        now_ts = time.time()
        existing = self._orders.get(order_id)
        if existing is None:
            existing = LiveOrderState(
                order_id=order_id,
                token_id=str(msg.get("asset_id") or ""),
                side=str(msg.get("side") or ""),
                price=float(msg.get("price") or 0.0),
                size=float(msg.get("original_size") or msg.get("size") or 0.0),
                status=str(msg.get("type") or "PLACEMENT"),
                size_matched=float(msg.get("size_matched") or 0.0),
                created_ts=now_ts,
                updated_ts=now_ts,
            )
            self._orders[order_id] = existing
            return

        existing.status = str(msg.get("type") or existing.status)
        existing.size_matched = float(msg.get("size_matched") or existing.size_matched)
        existing.updated_ts = now_ts

    def _handle_user_trade_event(self, msg: dict[str, Any]) -> None:
        status = str(msg.get("status") or "")
        for maker_order in msg.get("maker_orders", []) or []:
            if not isinstance(maker_order, dict):
                continue
            order_id = str(maker_order.get("order_id") or "")
            if not order_id:
                continue
            state = self._orders.get(order_id)
            if state is None:
                continue
            matched = float(maker_order.get("matched_amount") or 0.0)
            state.size_matched = max(state.size_matched, matched)
            if status:
                state.status = status
            state.updated_ts = time.time()

        self._pnl.ingest_user_trade(msg, known_order_ids=set(self._orders.keys()))

    # ── idempotency ───────────────────────────────────────────────────

    def _get_idempotent(self, key: str) -> LiveOrderResult | None:
        self._prune_idem()
        record = self._idem.get(key)
        if record is None:
            return None
        return record.result

    def _set_idempotent(self, key: str, result: LiveOrderResult) -> None:
        self._prune_idem()
        self._idem[key] = IdempotencyRecord(key=key, result=result, created_ts=time.time())

    def _prune_idem(self) -> None:
        ttl = max(5.0, self.settings.execution_idempotency_ttl_s)
        now_ts = time.time()
        stale = [k for k, rec in self._idem.items() if now_ts - rec.created_ts > ttl]
        for key in stale:
            self._idem.pop(key, None)

    # ── low-level client calls ────────────────────────────────────────

    def _build_client(self) -> Any:
        try:
            from py_clob_client.client import ClobClient
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(
                "py-clob-client is required for live mode; install dependencies first"
            ) from exc

        signer = self.settings.polymarket_private_key.strip()
        if not signer:
            raise RuntimeError("POLYMARKET_PRIVATE_KEY is required for live execution")

        creds = self._load_or_derive_api_creds(ClobClient, signer)

        attempts: list[tuple[Any, ...]] = [
            (
                self.settings.clob_api_url,
                self.settings.clob_chain_id,
                signer,
                creds,
                self.settings.polymarket_signature_type,
                self.settings.polymarket_funder_address or None,
            ),
            (self.settings.clob_api_url, self.settings.clob_chain_id, signer, creds),
            (self.settings.clob_api_url, self.settings.clob_chain_id, signer),
        ]

        for args in attempts:
            try:
                return ClobClient(*args)
            except TypeError:
                continue

        return ClobClient(
            host=self.settings.clob_api_url,
            chain_id=self.settings.clob_chain_id,
            key=signer,
            creds=creds,
            signature_type=self.settings.polymarket_signature_type,
            funder=self.settings.polymarket_funder_address or None,
        )

    def _load_or_derive_api_creds(self, client_cls: Any, signer: str) -> Any:
        if (
            self.settings.polymarket_api_key
            and self.settings.polymarket_api_secret
            and self.settings.polymarket_api_passphrase
        ):
            return {
                "apiKey": self.settings.polymarket_api_key,
                "secret": self.settings.polymarket_api_secret,
                "passphrase": self.settings.polymarket_api_passphrase,
            }

        temp_client = None
        try:
            temp_client = client_cls(self.settings.clob_api_url, self.settings.clob_chain_id, signer)
        except TypeError:
            temp_client = client_cls(
                host=self.settings.clob_api_url,
                chain_id=self.settings.clob_chain_id,
                key=signer,
            )

        derive_candidates = (
            "create_or_derive_api_creds",
            "create_or_derive_api_key",
            "createOrDeriveApiKey",
        )
        for name in derive_candidates:
            method = getattr(temp_client, name, None)
            if method is None:
                continue
            creds = method()
            if creds:
                return creds

        return None

    def _call_create(self, request: LiveOrderRequest) -> Any:
        if self._client is None:
            raise RuntimeError("live client not initialized")

        payload = {
            "tokenID": request.token_id,
            "token_id": request.token_id,
            "price": request.price,
            "size": request.size,
            "side": request.side.upper(),
        }
        opts = {
            "tickSize": request.tick_size,
            "tick_size": request.tick_size,
            "negRisk": request.neg_risk,
            "neg_risk": request.neg_risk,
        }

        for method_name in ("create_and_post_order", "createAndPostOrder"):
            method = getattr(self._client, method_name, None)
            if method is None:
                continue
            try:
                return method(payload, opts, request.order_type)
            except TypeError:
                try:
                    return method(payload, opts)
                except TypeError:
                    return method(payload)

        raise RuntimeError("CLOB client has no create order method")

    def _call_cancel(self, order_id: str) -> Any:
        if self._client is None:
            raise RuntimeError("live client not initialized")

        for method_name in ("cancel", "cancel_order", "cancelOrder"):
            method = getattr(self._client, method_name, None)
            if method is None:
                continue
            try:
                return method(order_id)
            except TypeError:
                return method([order_id])

        raise RuntimeError("CLOB client has no cancel method")

    def _call_get_open_orders(self) -> Any:
        if self._client is None:
            raise RuntimeError("live client not initialized")

        for method_name in ("get_open_orders", "getOpenOrders"):
            method = getattr(self._client, method_name, None)
            if method is not None:
                return method()
        raise RuntimeError("CLOB client has no get_open_orders method")

    # ── parse/utils ───────────────────────────────────────────────────

    def _parse_order_result(self, response: Any, attempts: int) -> LiveOrderResult:
        raw = _as_dict(response)
        order_id = str(raw.get("orderID") or raw.get("order_id") or raw.get("id") or "")
        status = str(raw.get("status") or raw.get("type") or "")
        ok = bool(order_id)
        error = "" if ok else (_extract_error(response) or "missing order id")
        return LiveOrderResult(ok=ok, order_id=order_id, status=status, error=error, attempts=attempts, raw=raw)

    def _extract_cancel_ok(self, response: Any) -> bool:
        raw = _as_dict(response)
        if not raw:
            return bool(response)
        for key in ("success", "ok", "cancelled", "canceled"):
            if key in raw:
                return bool(raw[key])
        # Some clients return only order id/status on successful cancel
        if raw.get("status") in {"CANCELLED", "CANCELED"}:
            return True
        if raw.get("orderID") or raw.get("order_id"):
            return True
        return False

    def _remember_order(self, order_id: str, request: LiveOrderRequest, status: str) -> None:
        now_ts = time.time()
        self._orders[order_id] = LiveOrderState(
            order_id=order_id,
            token_id=request.token_id,
            side=request.side.upper(),
            price=request.price,
            size=request.size,
            status=status or "PLACED",
            created_ts=now_ts,
            updated_ts=now_ts,
        )

    def _is_transient_error(self, error: str) -> bool:
        msg = error.lower()
        transient_markers = (
            "timeout",
            "tempor",
            "429",
            "rate limit",
            "connection reset",
            "connection aborted",
            "service unavailable",
            "bad gateway",
            "gateway timeout",
            "retry",
        )
        return any(marker in msg for marker in transient_markers)

    async def _sleep_backoff(self, attempt: int) -> None:
        base = max(0.01, self.settings.execution_retry_base_delay_s)
        cap = max(base, self.settings.execution_retry_max_delay_s)
        exp = min(cap, base * (2 ** (attempt - 1)))
        jitter = random.uniform(0.0, min(0.2, exp * 0.25))
        await asyncio.sleep(exp + jitter)


def _as_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if hasattr(value, "__dict__"):
        raw = dict(value.__dict__)
        return {str(k): v for k, v in raw.items()}
    return {}


def _extract_error(value: Any) -> str:
    raw = _as_dict(value)
    for key in ("error", "message", "detail", "reason"):
        if key in raw and raw[key] is not None:
            return str(raw[key])
    return ""
