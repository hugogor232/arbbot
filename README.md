# Finabot

Passive market maker for Polymarket 15-minute crypto markets.

## Strategy summary
- Maker-only passive bids on YES and NO
- Trade only when combined bid cost is below a configurable threshold
- Keep orders alive when valid (avoid cancel/repost churn)
- Risk managed by worst-case market-outcome loss
- Binance used only as a risk shock filter, not directional alpha

## Traded assets
The bot discovers all live crypto 15-minute Up/Down markets, but it only trades the hardcoded asset set defined in configuration:
- BTC
- ETH
- XRP
- SOL

## Development workflow
For each feature:
1. Add/extend a dedicated test file to validate input data + calculations.
2. Run tests and inspect outputs.
3. Implement production module.
4. Re-run tests.

## Current implementation status
- [x] Phase 0 scaffold
- [x] Phase 1 market discovery test-first
- [x] Phase 2 Polymarket WS ingestion
- [ ] Phase 3 eligibility engine
- [x] Turnover planning for current/next market selection
- [ ] Phase 4 passive order lifecycle
- [ ] Phase 5 fill tracking + inventory
- [ ] Phase 6 worst-case risk manager
- [ ] Phase 7 end-window guard
- [ ] Phase 8 Binance shock risk module
- [ ] Phase 9 metrics + reporting

## Quick start
```bash
cd /home/ec2-user/finabot
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m unittest discover -s tests -p 'test_*.py'
```
