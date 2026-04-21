# BTC 5m Polymarket CLI

A fast terminal tool for trading the 5-minute BTC markets on Polymarket.

I’ve spent a lot of time trading these short-term markets — both manually and with bots.  
What I found is:

- bots are fast, but often overfit or miss context  
- manual trading works, **if you can stay disciplined and execute fast**

This tool is built for that second case.

> If you can control your emotions and follow signals, this is one of the fastest and cleanest ways to trade these markets.

---

## What It Does

Everything you need, in one focused terminal view:

- live BTC price + “price to beat”
- real-time Up / Down order book
- market lean + short-term momentum
- live alpha signals (not just raw data)
- position tracking + PnL
- instant keyboard execution (no UI friction)

---

## Alpha

This is not just a dashboard — it tries to surface actual edge:

- **Composite Technical + Delta signal**
- **Window-based momentum + flow analysis**
- **Last-second arbitrage / momentum model**
- Cross-venue validation (Binance / Coinbase vs Polymarket)

The goal is simple:
> help decide when to trade — and more importantly, when not to

---

## Why Terminal?

- no distractions
- faster than UI clicking
- instant execution
- fully focused on one market at a time

Think:
> minimal interface, maximum signal

---

## Setup

### 1. Clone the repo

```bash
git clone https://github.com/ismailmoazami/btc-5m-polymarket-cli.git
cd btc-5m-polymarket-cli
```

### 2. Create a virtual environment

If you already use a `.venv`, you can keep using it.

```bash
uv venv .venv
source .venv/bin/activate
```

### 3. Install dependencies

```bash
uv pip install py-clob-client python-dotenv websocket-client
```

### 4. Create your `.env`

Create a `.env` file in the repo root:

```bash
touch .env
```

Then fill it like this:

```env
PK=0xyour_private_key
POLYMARKET_PROXY_ADDRESS=Your Polymarket account proxy address
```

Notes:

- `PK` and `POLYMARKET_PROXY_ADDRESS` are required for trading
- if you only want to watch the market and not trade, you can run without `PK`

---

## Run

Start the live trader:

```bash
python btc_5m_cli.py
```

For a one-time snapshot without the live terminal UI:

```bash
python btc_5m_cli.py --once
```

---

## Commands

- `u10`
  Buy `$10` of `Up` at market.
- `d1.5`
  Buy `$1.5` of `Down` at market.
- `su3`
  Sell `3` `Up` shares at market.
- `sdall`
  Sell all `Down` shares in the current market.
- `suall`
  Sell all `Up` shares in the current market.
- `r`
  Force a refresh.
- `q`
  Quit the CLI.

Quick pattern:

- `u<number>` = buy `Up`
- `d<number>` = buy `Down`
- `su<number>` = sell `Up` shares
- `sd<number>` = sell `Down` shares
- `suall` / `sdall` = sell the full position

---

## Philosophy

Most people lose in short-term markets because they:
- overtrade
- react to noise
- lack a clear framework

This tool is built to reduce that.

> clear signal → fast execution → no hesitation

---

## Notes

- built for personal use first
- still evolving
- use at your own risk

---

## Roadmap (maybe)

- multi-market scanner  
- better edge scoring  
- paper trading mode  
- logging + replay  
