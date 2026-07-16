# donchian-breakout-bot

[Portfolio](https://mouhamadou-dji.github.io/reapfx-landing/) · [Rate card](https://mouhamadou-dji.github.io/reapfx-landing/#rates) · [Contact](https://mouhamadou-dji.github.io/reapfx-landing/#contact)

Directional momentum bot for Bybit linear perpetuals — trades 1H Donchian channel breakouts on BTC, ETH, and SOL.

**Design law: react · limit · exit.** No discretion, no manual overrides once running.

## Strategy

- **Signal:** Bybit 1H klines, closed candles only
- **Indicator:** Donchian Channel — highest high / lowest low over N candles
- **Entry long:** close breaks above the upper band
- **Entry short:** close breaks below the lower band
- **Exit:** take-profit at an R:R target, stop-loss at the channel midline, or a max-hold timeout
- One position at a time, one instance per symbol

## Safety

- Hard stop-loss placed at the channel midline on every entry
- Daily loss limit as a percentage of balance
- Spread-toxicity and stale-price guards before any entry
- Atomic order placement lock + unresolved-order replay on restart
- Rejects entries if price already moved too far past the breakout level

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env   # fill in your Bybit API credentials
```

Set the symbol and its parameters in `Config` inside `bot.py`:

| Symbol | Channel period | Leverage | Margin |
|---|---|---|---|
| BTC | 20 | 5x | 40 |
| ETH | 20 | 5x | 40 |
| SOL | 14 | 4x | 30 |

## Run

```bash
python3 bot.py
```

## Disclaimer

Trading involves risk of loss. This is a personal research project, not financial advice — review the code and test on a small size before running unattended.
