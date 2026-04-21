# BTC 5m Polymarket CLI

Fast terminal trader for the live 5-minute BTC market on Polymarket.

It shows:

- live BTC price
- price to beat
- live Up/Down order book prices
- market lean and momentum
- live alpha ideas
- your live position and PnL
- fast command entry for buying and selling

## Setup

Create or use your local virtualenv, then install the few Python packages the CLI needs:

```bash
uv pip install --python .venv/bin/python py-clob-client python-dotenv websocket-client
```

Create a `.env` file with at least:

```env
PK=0xyour_private_key
POLYMARKET_PROXY_ADDRESS=Your Polymarket proxy address
```

## Run

```bash
python btc_5m_cli.py
```

One-shot snapshot mode:

```bash
python btc_5m_cli.py --once
```

## Commands

- `u10` buy `$10` of `Up`
- `d1.5` buy `$1.5` of `Down`
- `su3` sell `3` Up shares
- `sdall` sell all Down shares
- `r` refresh
- `q` quit

## What Makes It Nice

- live BTC stream from Polymarket RTDS
- live BTC spot tape from Binance and Coinbase for alpha
- live Up/Down market stream from the order book websocket
- first alpha strategy: last-second momentum arbitrage with a probabilistic edge model
- simple fast keyboard flow
- current-market-only view so the screen stays focused

## Push To GitHub

After creating your GitHub repo:

```bash
git remote add origin <your-repo-url>
git push -u origin master
```
