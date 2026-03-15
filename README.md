# Finabot

Passive market maker for Polymarket 15-minute crypto markets.

## Strategy summary
- Maker-only passive bids on YES and NO
- Entry only when `YES_bid + NO_bid < threshold`
- One active entry per asset (BTC/ETH/XRP/SOL)
- Worst-case exposure cap blocks new entries
- Lifecycle guard handles resting time, drift cancel, latency, cooldown
- Binance shock guard blocks new entries and can trigger emergency unwind

## Traded assets
The bot discovers all live crypto 15-minute Up/Down markets, but it only trades the hardcoded asset set defined in configuration:
- BTC
- ETH
- XRP
- SOL

## Runtime modes
- Paper mode (`paper_trade.py`):
	- Live Polymarket WS books + simulated passive fills (queue-ahead depletion)
	- CSV logging in `data/paper_trade_YYYYMMDD_HHMMSS.csv`
	- Rollover handling between 15m markets
	- Explicit kill switch support including partial states `yes_filled` / `no_filled`
- Live execution modules (P1 foundation):
	- `finabot/execution/live_executor.py` for signed create/cancel/replace + retries + idempotency + circuit breaker
	- `finabot/feeds/polymarket_user_feed.py` for authenticated user channel (`order` / `trade`)
	- `finabot/execution/live_pnl.py` for live-grade PnL aggregation (`gross`, `fees`, `rebate_estimate`, `net`)

## Current implementation status
- [x] Market discovery + turnover planning (current/next 15m markets)
- [x] Polymarket WS orderbook ingestion
- [x] Eligibility engine + stale book guard
- [x] Passive order lifecycle (resting, drift cancel, latency, cooldown)
- [x] Fill tracking + inventory caps (single active entry per asset)
- [x] Worst-case exposure risk manager
- [x] Binance shock guard
- [x] Paper trade metrics + CSV reporting
- [x] Live execution P1 modules (executor + user feed + live-grade PnL ledger)

## Quick start
```bash
cd /home/ec2-user/finabot
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m unittest discover -s tests -p 'test_*.py'
```

## Run paper trader
```bash
cd /home/ec2-user/finabot
PYTHONPATH=. python3 paper_trade.py --duration 1800 --out-dir data
```

## Key outputs
- Paper run events and telemetry: `data/paper_trade_*.csv`
- Live execution tests: `tests/test_live_executor.py`, `tests/test_live_pnl.py`
