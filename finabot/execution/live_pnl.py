from __future__ import annotations

from dataclasses import dataclass
from math import pow
from typing import Any

from finabot.config import FinabotSettings, SETTINGS


@dataclass
class PositionState:
    token_id: str
    qty: float = 0.0
    last_mark: float = 0.0


@dataclass
class LivePnlSnapshot:
    trades_count: int
    gross_notional_usdc: float
    gross_buy_usdc: float
    gross_sell_usdc: float
    fees_usdc: float
    rebate_fee_equivalent_usdc: float
    rebate_estimate_max_usdc: float
    net_cashflow_usdc: float
    inventory_mark_usdc: float
    net_pnl_usdc: float


class LivePnlLedger:
    """
    Live-grade PnL aggregation for Polymarket user-channel trade events.

    Anchored to Polymarket fee/rebate docs:
      fee = C × p × feeRate × (p × (1 - p))^exponent
      rebate_pool_share uses the same fee-equivalent curve.

    Notes:
      - Fees are represented in USDC-equivalent for consistent accounting,
        even when fee is collected in shares on buy orders.
      - `rebate_estimate_max_usdc` is an upper-bound estimate assuming a 100%
        share of the rebate pool for the order's fee-equivalent contribution.
    """

    def __init__(self, settings: FinabotSettings | None = None) -> None:
        self.settings = settings or SETTINGS
        self.positions: dict[str, PositionState] = {}
        self.trades_count = 0

        self.gross_notional_usdc = 0.0
        self.gross_buy_usdc = 0.0
        self.gross_sell_usdc = 0.0
        self.fees_usdc = 0.0
        self.rebate_fee_equivalent_usdc = 0.0
        self.rebate_estimate_max_usdc = 0.0
        self.net_cashflow_usdc = 0.0

    def ingest_user_trade(self, msg: dict[str, Any], known_order_ids: set[str]) -> int:
        """Ingest a user trade payload and return number of matched maker legs applied."""
        applied = 0
        default_fee_bps = max(0.0, self.settings.execution_fee_rate_default * 10_000.0)

        for maker_order in msg.get("maker_orders", []) or []:
            if not isinstance(maker_order, dict):
                continue
            order_id = str(maker_order.get("order_id") or "")
            if order_id not in known_order_ids:
                continue

            token_id = str(maker_order.get("asset_id") or msg.get("asset_id") or "")
            side = str(maker_order.get("side") or msg.get("side") or "").upper()
            price = _to_float(maker_order.get("price") or msg.get("price"))
            size = _to_float(maker_order.get("matched_amount") or msg.get("size"))
            fee_rate_bps = _to_float(maker_order.get("fee_rate_bps") or msg.get("fee_rate_bps"), default_fee_bps)

            if not token_id or side not in {"BUY", "SELL"}:
                continue
            if price <= 0.0 or size <= 0.0:
                continue

            self._apply_fill(
                token_id=token_id,
                side=side,
                price=price,
                size=size,
                fee_rate_bps=fee_rate_bps,
            )
            applied += 1

        return applied

    def update_mark(self, token_id: str, mark_price: float) -> None:
        if not token_id:
            return
        if mark_price <= 0.0:
            return
        pos = self.positions.get(token_id)
        if pos is None:
            self.positions[token_id] = PositionState(token_id=token_id, qty=0.0, last_mark=mark_price)
            return
        pos.last_mark = mark_price

    def snapshot(self) -> LivePnlSnapshot:
        inventory_mark = 0.0
        for pos in self.positions.values():
            if pos.last_mark > 0.0 and abs(pos.qty) > 0.0:
                inventory_mark += pos.qty * pos.last_mark

        net_pnl = self.net_cashflow_usdc + inventory_mark + self.rebate_estimate_max_usdc
        return LivePnlSnapshot(
            trades_count=self.trades_count,
            gross_notional_usdc=round(self.gross_notional_usdc, 8),
            gross_buy_usdc=round(self.gross_buy_usdc, 8),
            gross_sell_usdc=round(self.gross_sell_usdc, 8),
            fees_usdc=round(self.fees_usdc, 8),
            rebate_fee_equivalent_usdc=round(self.rebate_fee_equivalent_usdc, 8),
            rebate_estimate_max_usdc=round(self.rebate_estimate_max_usdc, 8),
            net_cashflow_usdc=round(self.net_cashflow_usdc, 8),
            inventory_mark_usdc=round(inventory_mark, 8),
            net_pnl_usdc=round(net_pnl, 8),
        )

    def _apply_fill(
        self,
        token_id: str,
        side: str,
        price: float,
        size: float,
        fee_rate_bps: float,
    ) -> None:
        notional = price * size
        fee = self._compute_fee_usdc(size=size, price=price, fee_rate_bps=fee_rate_bps)
        rebate_equiv = self._compute_fee_equivalent_usdc(size=size, price=price, fee_rate_bps=fee_rate_bps)
        rebate_est = rebate_equiv * max(0.0, self.settings.execution_maker_rebate_rate)

        pos = self.positions.get(token_id)
        if pos is None:
            pos = PositionState(token_id=token_id)
            self.positions[token_id] = pos
        pos.last_mark = price

        self.trades_count += 1
        self.gross_notional_usdc += notional
        self.fees_usdc += fee
        self.rebate_fee_equivalent_usdc += rebate_equiv
        self.rebate_estimate_max_usdc += rebate_est

        if side == "BUY":
            self.gross_buy_usdc += notional
            self.net_cashflow_usdc -= notional
            self.net_cashflow_usdc -= fee
            pos.qty += size
        else:
            self.gross_sell_usdc += notional
            self.net_cashflow_usdc += notional
            self.net_cashflow_usdc -= fee
            pos.qty -= size

    def _compute_fee_usdc(self, size: float, price: float, fee_rate_bps: float) -> float:
        raw = self._compute_fee_equivalent_usdc(size=size, price=price, fee_rate_bps=fee_rate_bps)
        if raw <= 0.0:
            return 0.0
        rounded = round(raw, 4)
        if rounded <= 0.0:
            return 0.0
        return max(0.0001, rounded)

    def _compute_fee_equivalent_usdc(self, size: float, price: float, fee_rate_bps: float) -> float:
        p = max(0.0, min(price, 1.0))
        fee_rate = max(0.0, fee_rate_bps) / 10_000.0
        exponent = max(0.0, self.settings.execution_fee_exponent_default)
        curve = p * (1.0 - p)
        return size * p * fee_rate * pow(curve, exponent)


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except Exception:  # noqa: BLE001
        return default
