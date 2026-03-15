from __future__ import annotations

from dataclasses import dataclass

from finabot.models import OrderBookState


def _visible_size_at_price(book: OrderBookState, price: float) -> float:
    for level_price, size in book.bid_levels:
        if abs(level_price - price) < 1e-12:
            return size
    return 0.0


@dataclass
class PassiveFillState:
    token_id: str
    posted_price: float
    order_size: float
    posted_ts: float
    queue_ahead_initial: float
    queue_ahead_remaining: float
    last_visible_size: float
    filled_size: float = 0.0
    filled: bool = False
    fill_ts: float = 0.0

    @property
    def remaining_size(self) -> float:
        return max(self.order_size - self.filled_size, 0.0)

    @classmethod
    def create_from_book(
        cls,
        token_id: str,
        posted_price: float,
        order_size: float,
        posted_ts: float,
        book: OrderBookState,
    ) -> PassiveFillState:
        visible_size = _visible_size_at_price(book, posted_price)
        return cls(
            token_id=token_id,
            posted_price=posted_price,
            order_size=order_size,
            posted_ts=posted_ts,
            queue_ahead_initial=visible_size,
            queue_ahead_remaining=visible_size,
            last_visible_size=visible_size,
        )

    def observe_book(self, book: OrderBookState, now_ts: float) -> bool:
        """
        Advance fill simulation on one book snapshot.

        Queue-ahead rule: any depletion at our price level first burns through
        the queue ahead of us (other resting orders ahead in time priority).

        Sweep rule: only a single-tick net depletion >= order_size is credited
        as a fill.  Small repricing moves (market-maker pulling and reposting)
        eat queue but do NOT fill our order — we would not realistically get
        filled on those ticks.
        """
        previous_filled = self.filled_size
        previous_ahead = self.queue_ahead_remaining
        previous_state = self.filled

        current_visible = _visible_size_at_price(book, self.posted_price)
        depletion = max(self.last_visible_size - current_visible, 0.0)

        if depletion > 0:
            # Queue ahead absorbs depletion first (time priority).
            ahead_consumed = min(self.queue_ahead_remaining, depletion)
            self.queue_ahead_remaining -= ahead_consumed
            net_depletion = depletion - ahead_consumed

            # Credit fill only when net depletion >= order_size in this single
            # tick — that signals a real taker sweep through our level.
            if net_depletion >= self.order_size - 1e-9 and self.remaining_size > 0:
                fill_size = min(self.remaining_size, net_depletion)
                self.filled_size += fill_size
                if self.filled_size >= self.order_size - 1e-9:
                    self.filled = True
                    self.fill_ts = now_ts

        self.last_visible_size = current_visible
        return (
            self.filled != previous_state
            or abs(self.filled_size - previous_filled) > 1e-9
            or abs(self.queue_ahead_remaining - previous_ahead) > 1e-9
        )