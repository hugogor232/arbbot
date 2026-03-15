"""
Execution lifecycle guard: enforces realistic quote management rules.

Rules per asset:
  min_resting_s        — quote must rest at least this long before auto-cancel
  cancel_latency_s     — once cancel is decided, entry stays fillable for this long
  repost_cooldown_s    — after any clear (complete/expire/cancel), wait before repost
  max_price_drift_ticks — trigger auto-cancel when bid drifts more than N ticks
"""
from __future__ import annotations

from finabot.config import FinabotSettings, SETTINGS


class ExecLifecycleGuard:
    """Per-asset execution lifecycle: resting, cancel latency, cooldown."""

    def __init__(
        self,
        assets: tuple[str, ...],
        settings: FinabotSettings | None = None,
    ) -> None:
        self.settings = settings or SETTINGS
        self._last_cleared_ts: dict[str, float] = {a: 0.0 for a in assets}

    # ── gate ───────────────────────────────────────────────────────────

    def can_post(self, asset: str, now_ts: float) -> bool:
        """True if repost cooldown has elapsed since the last clear for this asset."""
        last = self._last_cleared_ts.get(asset, 0.0)
        return (now_ts - last) >= self.settings.repost_cooldown_s

    # ── state transitions ──────────────────────────────────────────────

    def on_posted(self, asset: str, now_ts: float) -> None:  # noqa: ARG002
        """Called each time a new entry is posted (reserved for future use)."""
        pass

    def on_cleared(self, asset: str, now_ts: float) -> None:
        """Call on complete, expire, or cancel-confirmed for this asset."""
        self._last_cleared_ts[asset] = now_ts

    def initiate_cancel(self, asset: str, now_ts: float) -> float:  # noqa: ARG002
        """Return ts when the cancel will be confirmed (latency in the future)."""
        return now_ts + self.settings.cancel_latency_s

    # ── auto-cancel decision ───────────────────────────────────────────

    def should_cancel(
        self,
        entry: object,
        yes_book: object,
        no_book: object,
        now_ts: float,
    ) -> bool:
        """
        True when an open resting quote should be auto-cancelled:
          1. Entry status is still "open" (not partially filled)
          2. min_resting_s has elapsed
          3. Best bid drifted > max_price_drift_ticks ticks on either leg
        """
        if entry.status != "open":  # type: ignore[attr-defined]
            return False
        rested = now_ts - entry.yes_leg.posted_ts  # type: ignore[attr-defined]
        if rested < self.settings.min_resting_s:
            return False
        tick = 0.01  # standard Polymarket tick size
        yes_drift = abs(yes_book.bid - entry.yes_leg.posted_price)  # type: ignore[attr-defined]
        no_drift = abs(no_book.bid - entry.no_leg.posted_price)  # type: ignore[attr-defined]
        max_drift = self.settings.max_price_drift_ticks * tick
        return yes_drift > max_drift or no_drift > max_drift
