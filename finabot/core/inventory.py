"""
Inventory manager: multi-position tracking with worst-case exposure cap.

Worst-case logic per entry:
  open (neither leg filled)   → max(yes_bid, no_bid) * order_size
      (one leg eventually fills and resolves adversely, other never fills)
  yes_filled, no still open   → yes_bid * order_size   (YES resolves 0)
  no_filled,  yes still open  → no_bid  * order_size   (NO  resolves 0)
  complete / expired / cancelled → 0  (risk closed)
"""
from __future__ import annotations

from finabot.config import FinabotSettings, SETTINGS


def _entry_worst_case(entry: object) -> float:
    """Return worst-case USDC loss for a single open entry."""
    status = entry.status
    if status in ("complete", "expired", "cancelled"):
        return 0.0
    order_size = entry.yes_leg.order_size
    if status == "yes_filled":
        return entry.yes_leg.posted_price * order_size
    if status == "no_filled":
        return entry.no_leg.posted_price * order_size
    # open or pending_cancel
    return max(entry.yes_leg.posted_price, entry.no_leg.posted_price) * order_size


class InventoryManager:
    """Tracks multi-position open inventory with worst-case exposure cap."""

    def __init__(self, settings: FinabotSettings | None = None) -> None:
        self.settings = settings or SETTINGS
        self._entries: dict[str, list] = {}  # asset → list[VirtualEntry]

    # ── query ──────────────────────────────────────────────────────────

    def open_entries_for(self, asset: str) -> list:
        return self._entries.get(asset, [])

    def all_open_entries(self) -> list:
        result: list = []
        for entries in self._entries.values():
            result.extend(entries)
        return result

    def position_count(self, asset: str | None = None) -> int:
        if asset is not None:
            return len(self._entries.get(asset, []))
        return sum(len(v) for v in self._entries.values())

    def worst_case_exposure(self) -> float:
        """Total worst-case USDC loss across all open entries."""
        total = 0.0
        for entries in self._entries.values():
            for entry in entries:
                total += _entry_worst_case(entry)
        return total

    def open_states_str(self) -> str:
        """Human-readable summary: 'BTC:open,yes_filled  ETH:open'"""
        parts = []
        for asset in sorted(self._entries):
            entries = self._entries[asset]
            if not entries:
                continue
            statuses = ",".join(e.status for e in entries)
            parts.append(f"{asset}:{statuses}")
        return "  ".join(parts)

    # ── mutate ─────────────────────────────────────────────────────────

    def add_entry(self, entry: object) -> None:
        self._entries.setdefault(entry.asset, []).append(entry)  # type: ignore[attr-defined]

    def remove_entry(self, entry: object) -> None:
        """Remove by identity to avoid dataclass __eq__ issues."""
        asset = entry.asset  # type: ignore[attr-defined]
        self._entries[asset] = [e for e in self._entries.get(asset, []) if e is not entry]

    # ── risk gate ──────────────────────────────────────────────────────

    def can_add_entry(
        self,
        asset: str,
        yes_bid: float,
        no_bid: float,
        order_size: float,
    ) -> bool:
        if self.position_count(asset) >= self.settings.max_positions_per_asset:
            return False
        new_exposure = max(yes_bid, no_bid) * order_size
        if self.worst_case_exposure() + new_exposure > self.settings.max_worst_case_loss_usdc:
            return False
        return True
