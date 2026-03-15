"""
Finabot paper trading simulator.

Connects to live Polymarket WS for BTC, ETH, XRP, SOL 15-minute crypto markets.
On each book update, checks if YES_bid + NO_bid < pair_cost_threshold.
If eligible and no open position: records a virtual passive maker entry at current bid prices.

Fill simulation (honest):
    Queue-ahead + observed depletion at posted price.
    Only depletion beyond our queue-ahead credits simulated fill size.

Inventory / risk:
    Single active entry per asset at a time (plus max_positions_per_asset hard cap).
    Worst-case exposure cap (max_worst_case_loss_usdc) blocks new entries.

Execution lifecycle:
    min_resting_s       — quote must rest before auto-cancel
    cancel_latency_s    — cancel in-flight; old order still fillable during latency
    repost_cooldown_s   — after any clear, wait before reposting
    max_price_drift_ticks — triggers auto-cancel when bid drifts too far

Resulting P&L:
  Both legs fill    →  pnl = 1.0 - pair_cost  (guaranteed regardless of outcome)
    Partial expired   →  conservative pnl = -filled_leg_price
    No fill expired   →  pnl = 0.0

Output:
  - stdout: key events (SCAN every 30s, ENTRY, FILL_*, ROLLOVER, EXPIRED)
  - CSV in data/paper_trade_YYYYMMDD_HHMMSS.csv

Usage:
  cd /home/ec2-user/finabot
  PYTHONPATH=. python3 paper_trade.py [--duration 1800] [--out-dir data]
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from finabot.config import SETTINGS, FinabotSettings
from finabot.core.eligibility import EligibilityEngine
from finabot.core.exec_lifecycle import ExecLifecycleGuard
from finabot.core.fill_model import PassiveFillState
from finabot.core.inventory import InventoryManager
from finabot.core.turnover import AssetTurnover, MarketTurnoverEngine
from finabot.feeds.binance_feed import BinanceFeed
from finabot.feeds.market_registry import MarketRegistry
from finabot.feeds.polymarket_feed import PolymarketFeed
from finabot.models import MarketSpec, OrderBookState


# ──────────────────────────── domain models ────────────────────────────


@dataclass
class VirtualLeg:
    leg: str            # "YES" | "NO"
    fill_state: PassiveFillState

    @property
    def token_id(self) -> str:
        return self.fill_state.token_id

    @property
    def posted_price(self) -> float:
        return self.fill_state.posted_price

    @property
    def posted_ts(self) -> float:
        return self.fill_state.posted_ts

    @property
    def queue_ahead(self) -> float:
        return self.fill_state.queue_ahead_initial

    @property
    def queue_remaining(self) -> float:
        return self.fill_state.queue_ahead_remaining

    @property
    def order_size(self) -> float:
        return self.fill_state.order_size

    @property
    def filled(self) -> bool:
        return self.fill_state.filled

    @property
    def fill_ts(self) -> float:
        return self.fill_state.fill_ts

    @property
    def filled_size(self) -> float:
        return self.fill_state.filled_size


@dataclass
class VirtualEntry:
    asset: str
    market_slug: str
    yes_leg: VirtualLeg
    no_leg: VirtualLeg
    pair_cost: float
    entry_ts: float
    status: str = "open"   # open | yes_filled | no_filled | complete | expired | pending_cancel | cancelled
    pnl: float = 0.0
    cancel_confirm_ts: float = 0.0  # set when status == pending_cancel

    def update_fills(
        self,
        yes_book: OrderBookState,
        no_book: OrderBookState,
        now_ts: float,
    ) -> bool:
        """Apply queue-ahead depletion logic. Returns True if fill state changed."""
        prev = self.status

        self.yes_leg.fill_state.observe_book(yes_book, now_ts)
        self.no_leg.fill_state.observe_book(no_book, now_ts)

        if self.yes_leg.filled and self.no_leg.filled:
            self.status = "complete"
            # Both resolve: one pays 1.0, other 0.0 → always collect 1.0
            self.pnl = round(1.0 - self.pair_cost, 6)
        elif self.yes_leg.filled:
            self.status = "yes_filled"
        elif self.no_leg.filled:
            self.status = "no_filled"

        return self.status != prev

    def expire(self) -> None:
        """Called at rollover or end of run without both legs filling."""
        self.status = "expired"
        # Conservative valuation at expiry when only one side got filled:
        # we keep a directional position with worst-case payout of 0.
        # PnL is kept per-share (same convention as complete pnl=1-pair_cost).
        if self.yes_leg.filled and not self.no_leg.filled:
            self.pnl = -round(self.yes_leg.posted_price, 6)
        elif self.no_leg.filled and not self.yes_leg.filled:
            self.pnl = -round(self.no_leg.posted_price, 6)
        elif self.yes_leg.filled and self.no_leg.filled:
            self.pnl = round(1.0 - self.pair_cost, 6)
        else:
            self.pnl = 0.0

    @property
    def expired_partial(self) -> bool:
        return self.status == "expired" and (self.yes_leg.filled ^ self.no_leg.filled)


# ──────────────────────────── paper trader ────────────────────────────


class PaperTrader:
    SCAN_INTERVAL_S = 30
    CSV_FLUSH_EVERY = 200
    CSV_FIELDS = [
        "time", "event", "asset", "market_slug", "yes_bid", "no_bid", "pair_cost", "edge", "remaining_s",
        "yes_depth", "no_depth", "yes_filled", "no_filled", "pnl", "pair_lt_1", "pair_lt_099", "eligible",
        "reason", "position", "positions", "worst_case_exposure", "ws_events", "pair_checks",
        "pair_lt_1_count", "pair_lt_1_rate", "pair_lt_099_count", "pair_lt_099_rate",
        "entries", "open_positions", "open_states", "complete", "partial", "expired",
        "expired_partial", "expired_no_fill",
        "kill_switch_count",
        "cancel_count", "nearest_close_s", "from_slug", "status",
    ]

    def __init__(
        self,
        settings: FinabotSettings | None = None,
        out_dir: str = "data",
    ) -> None:
        self.settings = settings or SETTINGS
        self.turnover = MarketTurnoverEngine(settings=self.settings)
        self.eligibility = EligibilityEngine(settings=self.settings)
        self.registry = MarketRegistry(settings=self.settings)
        self.feed = PolymarketFeed(settings=self.settings)

        self.binance = BinanceFeed(assets=self.settings.trade_assets, settings=self.settings)
        self.inventory = InventoryManager(settings=self.settings)
        self.lifecycle = ExecLifecycleGuard(self.settings.trade_assets, settings=self.settings)
        self.closed_entries: deque[VirtualEntry] = deque(maxlen=200)
        self.completed_samples: deque[tuple[str, float, float, float, float]] = deque(maxlen=30)
        self.entries_detected: int = 0
        self.complete_count: int = 0
        self.expired_count: int = 0
        self.expired_partial_count: int = 0
        self.expired_no_fill_count: int = 0
        self.kill_switch_count: int = 0
        self.cancel_count: int = 0
        self.total_pnl: float = 0.0

        self.pair_checks_total: dict[str, int] = {asset: 0 for asset in self.settings.trade_assets}
        self.pair_checks_lt_1: dict[str, int] = {asset: 0 for asset in self.settings.trade_assets}
        self.pair_checks_lt_099: dict[str, int] = {asset: 0 for asset in self.settings.trade_assets}
        self._binance_block_until: dict[str, float] = {asset: 0.0 for asset in self.settings.trade_assets}

        path = Path(out_dir)
        path.mkdir(parents=True, exist_ok=True)
        tag = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self.csv_path = path / f"paper_trade_{tag}.csv"
        self._csv_file = open(self.csv_path, "w", newline="", buffering=1)
        self._csv_writer = csv.DictWriter(self._csv_file, fieldnames=self.CSV_FIELDS, extrasaction="ignore")
        self._csv_writer.writeheader()
        self._csv_pending_rows = 0

    # ── helpers ──────────────────────────────────────────────────────

    @staticmethod
    def _utc() -> str:
        return datetime.now(timezone.utc).strftime("%H:%M:%S")

    def _emit(self, event: str, asset: str, market_slug: str, **kw) -> None:
        row = {
            "time": self._utc(),
            "event": event,
            "asset": asset,
            "market_slug": market_slug,
            **kw,
        }
        csv_row = {field: row.get(field, "") for field in self.CSV_FIELDS}
        self._csv_writer.writerow(csv_row)
        self._csv_pending_rows += 1
        if self._csv_pending_rows >= self.CSV_FLUSH_EVERY:
            self._csv_file.flush()
            self._csv_pending_rows = 0

        extra = "  ".join(f"{k}={v}" for k, v in kw.items())
        slug_short = market_slug[-14:] if len(market_slug) > 14 else market_slug
        print(f"[{row['time']}] {event:<22} {asset:<4}  {slug_short}  {extra}", flush=True)

    def _flush_csv(self) -> None:
        try:
            self._csv_file.flush()
        finally:
            self._csv_file.close()

    def _binance_shock_active(self, asset: str, now_ts: float) -> bool:
        """True when Binance move is too strong; also extends per-asset post-shock cooldown."""
        if not self.binance.is_fresh(asset, now_ts, max_age_s=2.0):
            return False

        move_250ms = abs(self.binance.pct_change(asset, now_ts, 0.25))
        move_1s = abs(self.binance.pct_change(asset, now_ts, 1.0))
        shock = (
            move_250ms >= self.settings.binance_shock_250ms
            or move_1s >= self.settings.binance_shock_1s
        )
        if shock:
            block_until = now_ts + self.settings.binance_shock_cooldown_s
            prev = self._binance_block_until.get(asset, 0.0)
            self._binance_block_until[asset] = max(prev, block_until)
        return shock

    # ── per-event logic ───────────────────────────────────────────────

    def _process_asset(
        self,
        asset: str,
        market: MarketSpec,
        now_ts: float,
    ) -> None:
        yes_book = self.feed.get_book(market.yes_token_id)
        no_book = self.feed.get_book(market.no_token_id)
        if yes_book is None or no_book is None:
            return

        result = self.eligibility.check(yes_book, no_book, now_ts)
        pair_cost = result.pair_cost
        self.pair_checks_total[asset] += 1
        if pair_cost < 1.0:
            self.pair_checks_lt_1[asset] += 1
        if pair_cost < 0.99:
            self.pair_checks_lt_099[asset] += 1
        remaining_s = max(0.0, market.end_ts - now_ts)
        shock_now = self._binance_shock_active(asset, now_ts)
        block_until = self._binance_block_until.get(asset, 0.0)
        blocked_by_shock = now_ts < block_until

        # ── update fills and lifecycle on every open entry for this asset ──
        for entry in list(self.inventory.open_entries_for(asset)):
            if entry.market_slug != market.slug:
                continue

            # confirm pending cancel once latency has elapsed
            if entry.status == "pending_cancel" and now_ts >= entry.cancel_confirm_ts:
                self.inventory.remove_entry(entry)
                self.lifecycle.on_cleared(asset, now_ts)
                self.cancel_count += 1
                self._emit(
                    "CANCEL_CONFIRMED",
                    asset,
                    market.slug,
                    yes_posted=f"{entry.yes_leg.posted_price:.4f}",
                    no_posted=f"{entry.no_leg.posted_price:.4f}",
                    rested_s=f"{now_ts - entry.entry_ts:.1f}",
                )
                continue

            # update fills (still runs during pending_cancel — order is fillable)
            changed = entry.update_fills(yes_book, no_book, now_ts)
            if changed:
                pnl_str = f"{entry.pnl:+.6f}" if entry.status == "complete" else "?"
                self._emit(
                    f"FILL_{entry.status.upper()}",
                    asset,
                    market.slug,
                    yes_bid=f"{entry.yes_leg.posted_price:.4f}",
                    no_bid=f"{entry.no_leg.posted_price:.4f}",
                    yes_queue_remaining=f"{entry.yes_leg.queue_remaining:.2f}",
                    no_queue_remaining=f"{entry.no_leg.queue_remaining:.2f}",
                    yes_filled_size=f"{entry.yes_leg.filled_size:.2f}",
                    no_filled_size=f"{entry.no_leg.filled_size:.2f}",
                    yes_filled=entry.yes_leg.filled,
                    no_filled=entry.no_leg.filled,
                    pnl=pnl_str,
                    remaining_s=f"{remaining_s:.0f}",
                )
                if entry.status == "complete":
                    self.inventory.remove_entry(entry)
                    self.lifecycle.on_cleared(asset, now_ts)
                    self.closed_entries.append(entry)
                    self.complete_count += 1
                    self.total_pnl += entry.pnl
                    yes_dt = entry.yes_leg.fill_ts - entry.entry_ts
                    no_dt = entry.no_leg.fill_ts - entry.entry_ts
                    self.completed_samples.append((entry.asset, entry.pair_cost, entry.pnl, yes_dt, no_dt))
                    continue

            # auto-cancel: price drifted beyond tolerance and min resting elapsed
            if entry.status == "open" and shock_now:
                entry.cancel_confirm_ts = self.lifecycle.initiate_cancel(asset, now_ts)
                entry.status = "pending_cancel"
                self._emit(
                    "CANCEL_BINANCE_SHOCK",
                    asset,
                    market.slug,
                    bnb_250ms=f"{self.binance.pct_change(asset, now_ts, 0.25):+.4%}",
                    bnb_1s=f"{self.binance.pct_change(asset, now_ts, 1.0):+.4%}",
                    cooldown_s=f"{self.settings.binance_shock_cooldown_s:.1f}",
                )
                continue

            if entry.status in ("yes_filled", "no_filled") and shock_now:
                self._trigger_kill_switch("BINANCE_SHOCK_PARTIAL", now_ts, asset=asset)
                return

            if (
                entry.status == "open"
                and self.lifecycle.should_cancel(entry, yes_book, no_book, now_ts)
            ):
                entry.cancel_confirm_ts = self.lifecycle.initiate_cancel(asset, now_ts)
                entry.status = "pending_cancel"
                self._emit(
                    "CANCEL_INITIATED",
                    asset,
                    market.slug,
                    yes_posted=f"{entry.yes_leg.posted_price:.4f}",
                    no_posted=f"{entry.no_leg.posted_price:.4f}",
                    yes_now=f"{yes_book.bid:.4f}",
                    no_now=f"{no_book.bid:.4f}",
                    rested_s=f"{now_ts - entry.entry_ts:.1f}",
                    latency_s=f"{self.settings.cancel_latency_s:.2f}",
                )

        # ── new entry if eligible, lifecycle and inventory caps allow ──
        market_age_s = max(0.0, now_ts - market.start_ts)
        has_open_entry = len(self.inventory.open_entries_for(asset)) > 0
        if (
            result.eligible
            and market_age_s >= self.settings.no_new_quotes_first_s
            and remaining_s > self.settings.no_new_quotes_last_s
            and not has_open_entry
            and not blocked_by_shock
            and self.lifecycle.can_post(asset, now_ts)
            and self.inventory.can_add_entry(
                asset, result.yes_bid, result.no_bid, market.min_order_size
            )
        ):
            new_entry = VirtualEntry(
                asset=asset,
                market_slug=market.slug,
                yes_leg=VirtualLeg(
                    "YES",
                    PassiveFillState.create_from_book(
                        token_id=market.yes_token_id,
                        posted_price=result.yes_bid,
                        order_size=market.min_order_size,
                        posted_ts=now_ts,
                        book=yes_book,
                    ),
                ),
                no_leg=VirtualLeg(
                    "NO",
                    PassiveFillState.create_from_book(
                        token_id=market.no_token_id,
                        posted_price=result.no_bid,
                        order_size=market.min_order_size,
                        posted_ts=now_ts,
                        book=no_book,
                    ),
                ),
                pair_cost=result.pair_cost,
                entry_ts=now_ts,
            )
            self.inventory.add_entry(new_entry)
            self.lifecycle.on_posted(asset, now_ts)
            self.entries_detected += 1
            wc = self.inventory.worst_case_exposure()
            self._emit(
                "ENTRY",
                asset,
                market.slug,
                yes_bid=f"{result.yes_bid:.4f}",
                no_bid=f"{result.no_bid:.4f}",
                pair_cost=f"{result.pair_cost:.4f}",
                edge=f"{1.0 - result.pair_cost:+.4f}",
                remaining_s=f"{remaining_s:.0f}",
                yes_depth=f"{yes_book.bid_depth_shares:.0f}",
                no_depth=f"{no_book.bid_depth_shares:.0f}",
                order_size=f"{market.min_order_size:.2f}",
                yes_queue_ahead=f"{new_entry.yes_leg.queue_ahead:.2f}",
                no_queue_ahead=f"{new_entry.no_leg.queue_ahead:.2f}",
                positions=self.inventory.position_count(asset),
                worst_case=f"{wc:.2f}",
                bnb_price=f"{self.binance.get_price(asset) or 0.0:.2f}",
            )

    # ── periodic SCAN ─────────────────────────────────────────────────

    def _scan_all(self, plan: dict[str, AssetTurnover], now_ts: float) -> None:
        for asset in self.settings.trade_assets:
            pa = plan.get(asset)
            if pa is None or pa.current_market is None:
                continue
            market = pa.current_market
            yes_book = self.feed.get_book(market.yes_token_id)
            no_book = self.feed.get_book(market.no_token_id)
            if yes_book is None or no_book is None:
                self._emit("SCAN", asset, market.slug, status="no_book")
                continue
            result = self.eligibility.check(yes_book, no_book, now_ts)
            entries = self.inventory.open_entries_for(asset)
            if not entries:
                position = "none"
            elif len(entries) == 1:
                position = entries[0].status.upper()
            else:
                position = f"{len(entries)}x:{','.join(e.status for e in entries)}"
            remaining_s = max(0.0, market.end_ts - now_ts)
            self._emit(
                "SCAN",
                asset,
                market.slug,
                yes_bid=f"{yes_book.bid:.4f}",
                no_bid=f"{no_book.bid:.4f}",
                pair_cost=f"{result.pair_cost:.4f}",
                pair_lt_1=result.pair_cost < 1.0,
                pair_lt_099=result.pair_cost < 0.99,
                eligible=result.eligible,
                reason=result.reason,
                position=position,
                remaining_s=f"{remaining_s:.0f}",
            )

    def _heartbeat(self, plan: dict[str, AssetTurnover], now_ts: float) -> None:
        all_open = self.inventory.all_open_entries()
        partial_count = sum(1 for e in all_open if e.status in ("yes_filled", "no_filled"))
        open_count = self.inventory.position_count()
        open_states = self.inventory.open_states_str() or "none"
        wc = self.inventory.worst_case_exposure()
        checks_total = sum(self.pair_checks_total.values())
        checks_lt_1 = sum(self.pair_checks_lt_1.values())
        checks_lt_099 = sum(self.pair_checks_lt_099.values())
        rate_lt_1 = (checks_lt_1 / checks_total) if checks_total > 0 else 0.0
        rate_lt_099 = (checks_lt_099 / checks_total) if checks_total > 0 else 0.0

        nearest_close = None
        for asset in self.settings.trade_assets:
            pa = plan.get(asset)
            if pa is None or pa.current_market is None:
                continue
            remaining = max(0.0, pa.current_market.end_ts - now_ts)
            if nearest_close is None or remaining < nearest_close:
                nearest_close = remaining

        self._emit(
            "HEARTBEAT",
            "ALL",
            "summary",
            ws_events=self.feed.total_messages,
            pair_checks=checks_total,
            pair_lt_1_count=checks_lt_1,
            pair_lt_1_rate=f"{rate_lt_1:.3f}",
            pair_lt_099_count=checks_lt_099,
            pair_lt_099_rate=f"{rate_lt_099:.3f}",
            entries=self.entries_detected,
            open_positions=open_count,
            open_states=open_states,
            worst_case_exposure=f"{wc:.2f}",
            complete=self.complete_count,
            partial=partial_count,
            expired=self.expired_count,
            expired_partial=self.expired_partial_count,
            expired_no_fill=self.expired_no_fill_count,
            cancel_count=self.cancel_count,
            kill_switch_count=self.kill_switch_count,
            pnl=f"{self.total_pnl:+.6f}",
            nearest_close_s=f"{nearest_close:.0f}" if nearest_close is not None else "-",
            bnb=self.binance.prices_summary(now_ts),
            bnb_msgs=self.binance.total_messages,
        )

    def _trigger_kill_switch(self, reason: str, now_ts: float, asset: str | None = None) -> int:
        """Emergency close of open entries; explicitly includes partial states."""
        if asset is None:
            targets = list(self.inventory.all_open_entries())
        else:
            targets = list(self.inventory.open_entries_for(asset))

        if not targets:
            return 0

        closed_by_asset: set[str] = set()
        for entry in targets:
            status_before = entry.status
            entry.expire()
            self._emit(
                "KILL_SWITCH_EXIT",
                entry.asset,
                entry.market_slug,
                reason=reason,
                status_before=status_before,
                yes_filled=entry.yes_leg.filled,
                no_filled=entry.no_leg.filled,
                pnl=f"{entry.pnl:+.4f}",
            )
            self.inventory.remove_entry(entry)
            self.closed_entries.append(entry)
            self.expired_count += 1
            if entry.expired_partial:
                self.expired_partial_count += 1
            else:
                self.expired_no_fill_count += 1
            self.total_pnl += entry.pnl
            closed_by_asset.add(entry.asset)

        for closed_asset in closed_by_asset:
            if self.inventory.position_count(closed_asset) == 0:
                self.lifecycle.on_cleared(closed_asset, now_ts)

        self.kill_switch_count += 1
        self._emit(
            "KILL_SWITCH",
            asset or "ALL",
            "safety",
            reason=reason,
            closed=len(targets),
            scope="asset" if asset else "global",
        )
        return len(targets)

    # ── rollover ─────────────────────────────────────────────────────

    def _handle_rollover(
        self,
        asset: str,
        old_slug: str,
        new_slug: str,
        now_ts: float,
    ) -> None:
        for entry in list(self.inventory.open_entries_for(asset)):
            entry.expire()
            self._emit(
                "EXPIRED_ROLLOVER",
                asset,
                old_slug,
                yes_filled=entry.yes_leg.filled,
                no_filled=entry.no_leg.filled,
                pnl=f"{entry.pnl:+.4f}",
            )
            self.inventory.remove_entry(entry)
            self.closed_entries.append(entry)
            self.expired_count += 1
            if entry.expired_partial:
                self.expired_partial_count += 1
            else:
                self.expired_no_fill_count += 1
            self.total_pnl += entry.pnl
        if self.inventory.position_count(asset) == 0:
            self.lifecycle.on_cleared(asset, now_ts)
        self._emit("ROLLOVER", asset, new_slug, from_slug=old_slug[-14:])

    # ── main run loop ─────────────────────────────────────────────────

    async def run(self, duration_s: int = 1800) -> None:
        markets = self.registry.refresh()
        plan = self.turnover.build_plan(markets)
        subscribed = self.turnover.subscription_markets(plan)
        self.feed.set_markets(subscribed)

        print(f"[paper_trade] duration={duration_s}s  trade_assets={self.settings.trade_assets}", flush=True)
        print(
            f"[paper_trade] threshold={self.settings.pair_cost_threshold}  "
            f"min_price={self.settings.min_price}  max_price={self.settings.max_price}  "
            f"stale_book_s={self.settings.stale_book_s}",
            flush=True,
        )
        print(
            f"[paper_trade] no_new_quotes_first_s={self.settings.no_new_quotes_first_s}  "
            f"no_new_quotes_last_s={self.settings.no_new_quotes_last_s}",
            flush=True,
        )
        print(
            f"[paper_trade] max_pos={self.settings.max_positions_per_asset}  "
            f"max_wc={self.settings.max_worst_case_loss_usdc}  "
            f"min_resting={self.settings.min_resting_s}s  "
            f"cancel_latency={self.settings.cancel_latency_s}s  "
            f"cooldown={self.settings.repost_cooldown_s}s  "
            f"drift_ticks={self.settings.max_price_drift_ticks}  "
            f"bnb_shock_250ms={self.settings.binance_shock_250ms:.4%}  "
            f"bnb_shock_1s={self.settings.binance_shock_1s:.4%}  "
            f"bnb_cooldown={self.settings.binance_shock_cooldown_s:.1f}s",
            flush=True,
        )
        print(f"[paper_trade] subscribed_markets={len(subscribed)}  csv={self.csv_path}", flush=True)
        print(flush=True)

        feed_task = asyncio.create_task(self.feed.run())
        binance_task = asyncio.create_task(self.binance.run())
        deadline = time.time() + duration_s
        last_refresh = time.time()
        last_scan = 0.0
        prev_slugs: dict[str, str] = {
            a: (plan[a].current_market.slug if plan[a].current_market else "")
            for a in self.settings.trade_assets
        }

        try:
            while time.time() < deadline:
                try:
                    await asyncio.wait_for(self.feed.event_queue.get(), timeout=5.0)
                    event_received = True
                except asyncio.TimeoutError:
                    event_received = False
                now_ts = time.time()

                # ── periodic market refresh + rollover detection ──
                if now_ts - last_refresh >= self.settings.market_refresh_s:
                    try:
                        markets = self.registry.refresh()
                    except Exception as exc:
                        print(f"[{self._utc()}] refresh error: {exc}", flush=True)
                    else:
                        plan = self.turnover.build_plan(markets, now_ts=now_ts)
                        subscribed = self.turnover.subscription_markets(plan)
                        self.feed.set_markets(subscribed)
                        last_refresh = now_ts

                        for asset in self.settings.trade_assets:
                            pa = plan.get(asset)
                            slug = pa.current_market.slug if pa and pa.current_market else ""
                            prev = prev_slugs.get(asset, "")
                            if prev and slug and slug != prev:
                                self._handle_rollover(asset, prev, slug, now_ts)
                            prev_slugs[asset] = slug

                # ── fill + entry checks on every incoming WS event ──
                if event_received:
                    for asset in self.settings.trade_assets:
                        pa = plan.get(asset)
                        if pa is None or pa.current_market is None:
                            continue
                        self._process_asset(asset, pa.current_market, now_ts)

                # ── periodic scan (one line per asset) ──
                if now_ts - last_scan >= self.SCAN_INTERVAL_S:
                    self._scan_all(plan, now_ts)
                    self._heartbeat(plan, now_ts)
                    last_scan = now_ts

        except Exception as exc:
            self._trigger_kill_switch(f"RUNTIME_EXCEPTION:{type(exc).__name__}", time.time())
            raise

        finally:
            feed_task.cancel()
            binance_task.cancel()
            now_ts = time.time()
            for entry in list(self.inventory.all_open_entries()):
                entry.expire()
                self._emit(
                    "EXPIRED",
                    entry.asset,
                    entry.market_slug,
                    yes_filled=entry.yes_leg.filled,
                    no_filled=entry.no_leg.filled,
                    pnl=f"{entry.pnl:+.4f}",
                )
                self.inventory.remove_entry(entry)
                self.closed_entries.append(entry)
                self.expired_count += 1
                if entry.expired_partial:
                    self.expired_partial_count += 1
                else:
                    self.expired_no_fill_count += 1
                self.total_pnl += entry.pnl
            self._print_summary()
            self._flush_csv()
            print(f"[paper_trade] csv saved → {self.csv_path}", flush=True)

    def _print_summary(self) -> None:
        partial_open = sum(1 for e in self.inventory.all_open_entries() if e.status in ("yes_filled", "no_filled"))

        print(flush=True)
        print("=" * 65, flush=True)
        print("  PAPER TRADE SUMMARY", flush=True)
        print(f"  entries detected   : {self.entries_detected}", flush=True)
        print(f"  complete trades    : {self.complete_count}  pnl={self.total_pnl:+.6f}", flush=True)
        print(f"  partial open       : {partial_open}", flush=True)
        print(f"  cancelled quotes   : {self.cancel_count}", flush=True)
        print(f"  kill switches      : {self.kill_switch_count}", flush=True)
        print(f"  expired total      : {self.expired_count}", flush=True)
        print(f"    - partial fills  : {self.expired_partial_count}", flush=True)
        print(f"    - no fill        : {self.expired_no_fill_count}", flush=True)
        print(f"  total pnl          : {self.total_pnl:+.6f}", flush=True)
        if self.completed_samples:
            print(flush=True)
            print("  Completed trades detail (recent):", flush=True)
            for asset, pair_cost, pnl, yes_dt, no_dt in self.completed_samples:
                print(
                    f"    {asset}  cost={pair_cost:.4f}  pnl={pnl:+.6f}  "
                    f"yes_fill_in={yes_dt:.0f}s  no_fill_in={no_dt:.0f}s",
                    flush=True,
                )
        print("=" * 65, flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Finabot paper trading simulator")
    parser.add_argument("--duration", type=int, default=1800, help="Run duration in seconds (default: 1800)")
    parser.add_argument("--out-dir", type=str, default="data", help="Output directory for CSV (default: data)")
    args = parser.parse_args()

    trader = PaperTrader(settings=SETTINGS, out_dir=args.out_dir)
    asyncio.run(trader.run(duration_s=args.duration))


if __name__ == "__main__":
    main()
