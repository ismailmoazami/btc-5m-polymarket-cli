#!/usr/bin/env python3
"""
Fast BTC 5m Polymarket CLI trader.

Why this is a standalone file instead of modifying the existing bots:
- the UX needs a dedicated live terminal loop
- current-market positions/PnL come from public Data API endpoints
- market discovery is bucket-based for the recurring BTC 5m market
- order execution uses signed CLOB orders with curl-backed HTTP calls so it can
  survive environments where Python HTTP DNS resolution is unreliable
"""

from __future__ import annotations

import argparse
import curses
import json
import math
import os
import queue
import random
import re
import subprocess
import threading
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlencode

import dotenv
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import (
    ApiCreds,
    MarketOrderArgs,
    OrderType,
)
from py_clob_client.order_builder.constants import BUY, SELL

try:
    from websocket import create_connection, WebSocketException, WebSocketTimeoutException
except ImportError:
    create_connection = None

    class WebSocketException(Exception):
        pass

    class WebSocketTimeoutException(Exception):
        pass


dotenv.load_dotenv()


class Config:
    CLOB_HOST = os.getenv("CLOB_API_URL", "https://clob.polymarket.com")
    GAMMA_API_BASE = os.getenv("GAMMA_API_BASE", "https://gamma-api.polymarket.com")
    DATA_API_BASE = os.getenv("DATA_API_BASE", "https://data-api.polymarket.com")
    MARKET_WS_URL = os.getenv(
        "BTC5_MARKET_WS_URL",
        "wss://ws-subscriptions-clob.polymarket.com/ws/market",
    )
    RTDS_WS_URL = os.getenv(
        "BTC5_RTDS_WS_URL",
        "wss://ws-live-data.polymarket.com",
    )
    BINANCE_WS_URL = os.getenv(
        "BTC5_BINANCE_WS_URL",
        "wss://stream.binance.com:9443/ws/btcusdt@trade",
    )
    BINANCE_REST_BASE = os.getenv(
        "BTC5_BINANCE_REST_BASE",
        "https://api.binance.com",
    )
    COINBASE_WS_URL = os.getenv(
        "BTC5_COINBASE_WS_URL",
        "wss://ws-feed.exchange.coinbase.com",
    )
    DEFAULT_PROXY_ADDRESS = "0x6D3b8a79C57A1F4A5FF88F5410Fa34277d7DF9eF"

    CHAIN_ID = int(os.getenv("POLY_CHAIN_ID", "137"))
    SIGNATURE_TYPE = int(os.getenv("POLY_SIGNATURE_TYPE", os.getenv("SIGNATURE_TYPE", "2")))
    FUNDING_ADDRESS = (
        os.getenv("POLYMARKET_PROXY_ADDRESS")
        or os.getenv("POLY_PROXY_ADDRESS")
        or os.getenv("POLY_FUNDER")
        or os.getenv("FUNDER")
        or os.getenv("PROXY_FUNDER")
        or DEFAULT_PROXY_ADDRESS
    )
    USER_ADDRESS = (
        os.getenv("POLY_USER_ADDRESS")
        or os.getenv("USER_ADDRESS")
        or os.getenv("PROFILE_ADDRESS")
    )

    CURRENT_MARKET_POLL_SECONDS = float(os.getenv("BTC5_POLL_SECONDS", "4.0"))
    FORCE_REFRESH_AFTER_COMMAND_SECONDS = 0.05
    RTDS_PING_SECONDS = float(os.getenv("BTC5_RTDS_PING_SECONDS", "5.0"))
    MARKET_WS_PING_SECONDS = float(os.getenv("BTC5_MARKET_WS_PING_SECONDS", "10.0"))
    STREAM_RECONNECT_SECONDS = float(os.getenv("BTC5_STREAM_RECONNECT_SECONDS", "1.0"))
    MAX_STREAM_POINTS = int(os.getenv("BTC5_MAX_STREAM_POINTS", "240"))
    MAX_STREAM_TRADES = int(os.getenv("BTC5_MAX_STREAM_TRADES", "160"))
    MAX_CEX_POINTS = int(os.getenv("BTC5_MAX_CEX_POINTS", "2400"))
    BTC_RTDS_FILTER = os.getenv("BTC5_RTDS_FILTER", '{"symbol":"btc/usd"}')
    CEX_STALE_SECONDS = float(os.getenv("BTC5_CEX_STALE_SECONDS", "2.5"))
    ALPHA_MONITOR_WINDOW_SECONDS = int(os.getenv("BTC5_ALPHA_MONITOR_WINDOW_SECONDS", "180"))
    ALPHA_ACTIVE_WINDOW_SECONDS = int(os.getenv("BTC5_ALPHA_ACTIVE_WINDOW_SECONDS", "60"))
    ALPHA_MIN_SECONDS_REMAINING = int(os.getenv("BTC5_ALPHA_MIN_SECONDS_REMAINING", "8"))
    ALPHA_MIN_VOLUME_USD = float(os.getenv("BTC5_ALPHA_MIN_VOLUME_USD", "1000"))
    ALPHA_MIN_EDGE = float(os.getenv("BTC5_ALPHA_MIN_EDGE", "0.06"))
    ALPHA_MONTE_CARLO_PATHS = int(os.getenv("BTC5_ALPHA_MONTE_CARLO_PATHS", "1000"))
    ALPHA_DRIFT_LOOKBACK_SECONDS = int(os.getenv("BTC5_ALPHA_DRIFT_LOOKBACK_SECONDS", "24"))
    ALPHA_VOL_LOOKBACK_SECONDS = int(os.getenv("BTC5_ALPHA_VOL_LOOKBACK_SECONDS", "60"))
    ALPHA_HISTORY_SECONDS = int(os.getenv("BTC5_ALPHA_HISTORY_SECONDS", "1800"))
    ALPHA_TECH_ACTIVE_WINDOW_SECONDS = int(os.getenv("BTC5_ALPHA_TECH_ACTIVE_WINDOW_SECONDS", "180"))
    ALPHA_TECH_MIN_EDGE = float(os.getenv("BTC5_ALPHA_TECH_MIN_EDGE", "0.045"))
    ALPHA_TECH_MIN_CANDLES = int(os.getenv("BTC5_ALPHA_TECH_MIN_CANDLES", "21"))
    ALPHA_TECH_CANDLE_SECONDS = int(os.getenv("BTC5_ALPHA_TECH_CANDLE_SECONDS", "60"))
    ALPHA_TECH_TICK_BUCKET_SECONDS = int(os.getenv("BTC5_ALPHA_TECH_TICK_BUCKET_SECONDS", "2"))
    BINANCE_KLINE_LIMIT = int(os.getenv("BTC5_BINANCE_KLINE_LIMIT", "40"))

    BTC_5M_SERIES_ID = int(os.getenv("BTC5_SERIES_ID", "10684"))
    CHAINLINK_BTC_FEED_ID = os.getenv(
        "BTC5_CHAINLINK_FEED_ID",
        "0x00039d9e45394f473ab1f050a1b963e6b05351e52d71e507509ada0c95ed75b8",
    )
    CHAINLINK_LIVE_URL = (
        "https://data.chain.link/api/query-timescale"
        "?query=LIVE_STREAM_REPORTS_QUERY"
        "&variables=%7B%22feedId%22%3A%22"
        + CHAINLINK_BTC_FEED_ID
        + "%22%7D"
    )

    DEFAULT_TIMEOUT_SECONDS = float(os.getenv("BTC5_TIMEOUT_SECONDS", "8"))
    BUY_SLIPPAGE_TICKS = int(os.getenv("BTC5_BUY_SLIPPAGE_TICKS", "2"))
    SELL_SLIPPAGE_TICKS = int(os.getenv("BTC5_SELL_SLIPPAGE_TICKS", "2"))

    MARKET_LABEL = "BTC 5m"


class AppError(RuntimeError):
    pass


StyledTextLine = List[Tuple[str, str]]


def clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def now_ts() -> int:
    return int(time.time())


def bucket_start(timestamp: int) -> int:
    return (timestamp // 300) * 300


def slug_for_bucket(start_timestamp: int) -> str:
    return f"btc-updown-5m-{start_timestamp}"


def safe_float(value: Any, default: Optional[float] = None) -> Optional[float]:
    if value is None or value == "":
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def safe_int(value: Any, default: int = 0) -> int:
    if value is None or value == "":
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def format_tick_size(value: Any) -> str:
    numeric = safe_float(value, 0.01) or 0.01
    if numeric >= 0.1:
        return "0.1"
    if numeric >= 0.01:
        return "0.01"
    if numeric >= 0.001:
        return "0.001"
    return "0.0001"


def format_usd(value: Optional[float], places: int = 2) -> str:
    if value is None:
        return "n/a"
    return f"${value:,.{places}f}"


def format_signed_usd(value: Optional[float], places: int = 2) -> str:
    if value is None:
        return "n/a"
    sign = "+" if value >= 0 else "-"
    return f"{sign}${abs(value):,.{places}f}"


def format_num(value: Optional[float], places: int = 2) -> str:
    if value is None:
        return "n/a"
    return f"{value:,.{places}f}"


def format_prob(value: Optional[float]) -> str:
    if value is None:
        return "n/a"
    return f"{value * 100:.1f}%"


def format_cents(value: Optional[float]) -> str:
    if value is None:
        return "n/a"
    return f"{value * 100:.1f}c"


def format_signed_cents(value: Optional[float]) -> str:
    if value is None:
        return "n/a"
    sign = "+" if value >= 0 else "-"
    return f"{sign}{abs(value) * 100:.1f}c"


def format_pct(value: Optional[float], places: int = 1) -> str:
    if value is None:
        return "n/a"
    return f"{value:.{places}f}%"


def format_age(seconds: float) -> str:
    if seconds < 1:
        return "<1s"
    if seconds < 60:
        return f"{int(seconds)}s"
    minutes = int(seconds // 60)
    secs = int(seconds % 60)
    return f"{minutes}m {secs:02d}s"


def normal_cdf(value: float) -> float:
    return 0.5 * (1.0 + math.erf(value / math.sqrt(2.0)))


def parse_iso_timestamp(value: Any) -> Optional[float]:
    if not value or not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def normalize_private_key(raw_value: Optional[str]) -> Optional[str]:
    if raw_value is None:
        return None

    value = raw_value.strip()
    if not value:
        return None

    if (value.startswith('"') and value.endswith('"')) or (
        value.startswith("'") and value.endswith("'")
    ):
        value = value[1:-1].strip()

    if value.lower().startswith("pk="):
        value = value[3:].strip()

    return value


def is_hex_private_key(value: str) -> bool:
    candidate = value[2:] if value.lower().startswith("0x") else value
    return len(candidate) == 64 and re.fullmatch(r"[0-9a-fA-F]{64}", candidate) is not None


def parse_json_list(value: Any) -> List[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, list) else []
        except json.JSONDecodeError:
            return []
    return []


def sigmoid(value: float) -> float:
    clipped = clamp(value, -12.0, 12.0)
    return 1.0 / (1.0 + math.exp(-clipped))


def mean(values: List[float]) -> float:
    return sum(values) / len(values) if values else 0.0


def stddev(values: List[float]) -> float:
    if len(values) < 2:
        return 0.0
    avg = mean(values)
    variance = sum((value - avg) ** 2 for value in values) / len(values)
    return math.sqrt(variance)


def sign(value: float) -> float:
    if value > 0:
        return 1.0
    if value < 0:
        return -1.0
    return 0.0


def ema(values: List[float], period: int) -> Optional[float]:
    if len(values) < period or period <= 0:
        return None
    multiplier = 2.0 / (period + 1.0)
    current = mean(values[:period])
    for value in values[period:]:
        current = ((value - current) * multiplier) + current
    return current


def rsi(values: List[float], period: int = 14) -> Optional[float]:
    if len(values) < period + 1:
        return None
    gains: List[float] = []
    losses: List[float] = []
    for previous, current in zip(values, values[1:]):
        delta = current - previous
        gains.append(max(delta, 0.0))
        losses.append(abs(min(delta, 0.0)))
    avg_gain = mean(gains[-period:])
    avg_loss = mean(losses[-period:])
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def nearest_price_at_or_before(
    reports: List["ChainlinkPoint"], target_ts: int
) -> Optional[float]:
    candidate: Optional[float] = None
    for report in reports:
        if report.timestamp <= target_ts:
            candidate = report.price
            break
    return candidate


def nearest_price_at_or_after(
    reports: List["ChainlinkPoint"], target_ts: int
) -> Optional[float]:
    for report in reversed(reports):
        if report.timestamp >= target_ts:
            return report.price
    return None


def decode_chainlink_price(raw_value: str) -> float:
    return safe_float(raw_value, 0.0) / 1e18


class CurlJsonClient:
    def __init__(self, timeout_seconds: float = Config.DEFAULT_TIMEOUT_SECONDS):
        self.timeout_seconds = timeout_seconds

    def _request(
        self,
        method: str,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        body: Optional[Any] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> Any:
        if params:
            encoded = urlencode(
                {key: value for key, value in params.items() if value is not None},
                doseq=True,
            )
            if encoded:
                joiner = "&" if "?" in url else "?"
                url = f"{url}{joiner}{encoded}"

        command = [
            "curl",
            "-sS",
            "--compressed",
            "--max-time",
            str(self.timeout_seconds),
            "-X",
            method.upper(),
            url,
            "--write-out",
            "\n__HTTP_CODE__:%{http_code}",
        ]

        if headers:
            for key, value in headers.items():
                command.extend(["-H", f"{key}: {value}"])

        payload_text: Optional[str] = None
        if body is not None:
            if isinstance(body, str):
                payload_text = body
            else:
                payload_text = json.dumps(body)
            command.extend(["-H", "Content-Type: application/json", "-d", payload_text])

        result = subprocess.run(command, capture_output=True, text=True)
        if result.returncode != 0:
            raise AppError(result.stderr.strip() or result.stdout.strip() or "curl failed")

        stdout = result.stdout or ""
        marker = "__HTTP_CODE__:"
        if marker not in stdout:
            raise AppError("curl response missing HTTP status marker")

        body_text, _, status_text = stdout.rpartition(marker)
        status_code = safe_int(status_text.strip(), 0)
        body_text = body_text.rstrip("\n")

        if status_code < 200 or status_code >= 300:
            try:
                payload = json.loads(body_text) if body_text else {}
                message = payload.get("error") or payload.get("message") or body_text
            except json.JSONDecodeError:
                message = body_text
            raise AppError(f"HTTP {status_code}: {message}")

        if not body_text:
            return None
        try:
            return json.loads(body_text)
        except json.JSONDecodeError:
            return body_text

    def get_json(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> Any:
        return self._request("GET", url, headers=headers, params=params)

    def post_json(
        self,
        url: str,
        body: Any,
        headers: Optional[Dict[str, str]] = None,
    ) -> Any:
        return self._request("POST", url, headers=headers, body=body)

    def delete_json(
        self,
        url: str,
        body: Optional[Any] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Any:
        return self._request("DELETE", url, headers=headers, body=body)


@dataclass
class ChainlinkPoint:
    timestamp: int
    price: float
    bid: Optional[float] = None
    ask: Optional[float] = None


@dataclass
class CexPoint:
    timestamp: float
    price: float
    venue: str
    size: Optional[float] = None
    notional: Optional[float] = None


@dataclass
class CexVenueQuote:
    venue: str
    price: Optional[float] = None
    size: Optional[float] = None
    bid: Optional[float] = None
    ask: Optional[float] = None
    updated_at: Optional[float] = None
    venue_timestamp: Optional[float] = None


@dataclass
class CexCandle:
    start_ts: int
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0


@dataclass
class OutcomeQuote:
    name: str
    token_id: str
    midpoint: Optional[float] = None
    last_trade: Optional[float] = None
    gamma_bid: Optional[float] = None
    gamma_ask: Optional[float] = None
    best_bid_size: Optional[float] = None
    best_ask_size: Optional[float] = None
    book_bids: Dict[str, float] = field(default_factory=dict)
    book_asks: Dict[str, float] = field(default_factory=dict)

    @property
    def microprice(self) -> Optional[float]:
        if (
            self.gamma_bid is None
            or self.gamma_ask is None
            or self.best_bid_size is None
            or self.best_ask_size is None
        ):
            return None
        total = self.best_bid_size + self.best_ask_size
        if total <= 0:
            return None
        return (
            (self.gamma_ask * self.best_bid_size)
            + (self.gamma_bid * self.best_ask_size)
        ) / total

    @property
    def display_price(self) -> Optional[float]:
        if self.microprice is not None:
            return self.microprice
        if self.gamma_bid is not None and self.gamma_ask is not None:
            return (self.gamma_bid + self.gamma_ask) / 2.0
        return self.midpoint if self.midpoint is not None else self.last_trade

    def buy_reference(self) -> Optional[float]:
        values = [value for value in (self.midpoint, self.last_trade, self.gamma_ask) if value is not None]
        return max(values) if values else None

    def sell_reference(self) -> Optional[float]:
        values = [value for value in (self.midpoint, self.last_trade, self.gamma_bid) if value is not None]
        return min(values) if values else None


@dataclass
class PositionView:
    outcome: str
    asset: str
    size: float
    avg_price: float
    mark_price: Optional[float]
    current_value: Optional[float]
    cash_pnl: Optional[float]
    percent_pnl: Optional[float]
    redeemable: bool = False


@dataclass
class MarketContext:
    slug: str
    title: str
    condition_id: str
    start_ts: int
    end_ts: int
    up: OutcomeQuote
    down: OutcomeQuote
    tick_size: str
    fee_rate_bps: int
    neg_risk: bool
    order_min_size: Optional[float]
    price_to_beat: Optional[float] = None
    price_to_beat_source: Optional[str] = None


@dataclass
class AlphaIdea:
    name: str
    stance: str
    confidence_pct: Optional[float] = None
    fair_price: Optional[float] = None
    market_price: Optional[float] = None
    net_edge: Optional[float] = None
    fair_prob_up: Optional[float] = None
    market_prob_up: Optional[float] = None
    status: str = ""
    reasons: List[str] = field(default_factory=list)


@dataclass
class Snapshot:
    captured_at: float
    market: MarketContext
    chainlink_reports: List[ChainlinkPoint] = field(default_factory=list)
    current_price: Optional[float] = None
    price_to_beat: Optional[float] = None
    market_prob_up: Optional[float] = None
    bullish_pct: Optional[float] = None
    bearish_pct: Optional[float] = None
    momentum_reasons: List[str] = field(default_factory=list)
    positions: List[PositionView] = field(default_factory=list)
    trades: List[Dict[str, Any]] = field(default_factory=list)
    cex_points: List[CexPoint] = field(default_factory=list)
    cex_feeds: Dict[str, CexVenueQuote] = field(default_factory=dict)
    cex_price: Optional[float] = None
    alpha_ideas: List[AlphaIdea] = field(default_factory=list)
    status_note: str = ""
    btc_stream_at: Optional[float] = None
    market_stream_at: Optional[float] = None
    binance_stream_at: Optional[float] = None
    coinbase_stream_at: Optional[float] = None


class AuthContext:
    def __init__(self, http: CurlJsonClient):
        self.http = http
        self.private_key = normalize_private_key(os.getenv("PK"))
        self.client: Optional[ClobClient] = None
        self.creds: Optional[ApiCreds] = None
        self.user_address: Optional[str] = None

        if self.private_key:
            if not is_hex_private_key(self.private_key):
                raise AppError(
                    "Invalid PK in .env. Use a raw Ethereum private key like "
                    "PK=0x<64 hex chars>."
                )
            self.client = ClobClient(
                Config.CLOB_HOST,
                key=self.private_key,
                chain_id=Config.CHAIN_ID,
                signature_type=Config.SIGNATURE_TYPE,
                funder=Config.FUNDING_ADDRESS,
            )

            env_creds = self._env_api_creds()
            if env_creds:
                self.creds = env_creds
                self.client.set_api_creds(env_creds)

        if Config.USER_ADDRESS:
            self.user_address = Config.USER_ADDRESS
        elif Config.FUNDING_ADDRESS:
            self.user_address = Config.FUNDING_ADDRESS
        elif self.client is not None:
            self.user_address = self.client.get_address()

    @property
    def trading_enabled(self) -> bool:
        return self.client is not None

    def _env_api_creds(self) -> Optional[ApiCreds]:
        api_key = os.getenv("CLOB_API_KEY")
        secret = os.getenv("CLOB_SECRET")
        passphrase = os.getenv("CLOB_PASS_PHRASE")
        if api_key and secret and passphrase:
            return ApiCreds(api_key=api_key, api_secret=secret, api_passphrase=passphrase)
        return None

    def ensure_api_creds(self, force_refresh: bool = False) -> ApiCreds:
        if self.client is None:
            raise AppError("Trading is disabled because PK is not configured")
        if force_refresh:
            self.creds = None
            self.client.set_api_creds(None)
        if self.creds is not None:
            return self.creds

        try:
            creds = self.client.create_or_derive_api_creds()
        except Exception as exc:
            raise AppError(f"Failed to create or derive API creds: {exc}") from exc

        self.creds = creds
        self.client.set_api_creds(creds)
        return creds

class MarketEngine:
    def __init__(self, http: CurlJsonClient, auth: AuthContext):
        self.http = http
        self.auth = auth
        self._current_bucket: Optional[int] = None
        self._market: Optional[MarketContext] = None
        self._lock = threading.Lock()

    def _fetch_event_by_slug(self, slug: str) -> Dict[str, Any]:
        payload = self.http.get_json(f"{Config.GAMMA_API_BASE}/events/slug/{slug}")
        if not isinstance(payload, dict) or payload.get("slug") != slug:
            raise AppError(f"Could not load market slug {slug}")
        return payload

    def _extract_market_context(
        self,
        event_payload: Dict[str, Any],
        previous_payload: Optional[Dict[str, Any]],
    ) -> MarketContext:
        market = (event_payload.get("markets") or [None])[0]
        if not isinstance(market, dict):
            raise AppError(f"{event_payload.get('slug')} has no market payload")

        token_ids = parse_json_list(market.get("clobTokenIds"))
        outcomes = parse_json_list(market.get("outcomes"))
        if len(token_ids) < 2 or len(outcomes) < 2:
            raise AppError(f"{event_payload.get('slug')} missing token IDs or outcomes")

        outcome_map = dict(zip(outcomes, token_ids))
        up_token = outcome_map.get("Up", token_ids[0])
        down_token = outcome_map.get("Down", token_ids[1])

        start_dt = datetime.fromisoformat(event_payload["startTime"].replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(event_payload["endDate"].replace("Z", "+00:00"))

        tick_response = self.http.get_json(
            f"{Config.CLOB_HOST}/tick-size",
            params={"token_id": up_token},
        )
        neg_risk_response = self.http.get_json(
            f"{Config.CLOB_HOST}/neg-risk",
            params={"token_id": up_token},
        )
        fee_response = self.http.get_json(
            f"{Config.CLOB_HOST}/fee-rate",
            params={"token_id": up_token},
        )

        event_meta = event_payload.get("eventMetadata") or {}
        current_price_to_beat = safe_float(event_meta.get("priceToBeat"))

        prev_final_price: Optional[float] = None
        if isinstance(previous_payload, dict):
            prev_meta = previous_payload.get("eventMetadata") or {}
            prev_final_price = safe_float(prev_meta.get("finalPrice"))

        up_last_trade = safe_float(market.get("lastTradePrice"))
        up_gamma_bid = safe_float(market.get("bestBid"))
        up_gamma_ask = safe_float(market.get("bestAsk"))

        price_to_beat = current_price_to_beat
        price_to_beat_source = "event.priceToBeat" if current_price_to_beat is not None else None
        if price_to_beat is None and prev_final_price is not None:
            price_to_beat = prev_final_price
            price_to_beat_source = "prev_event.finalPrice"

        return MarketContext(
            slug=event_payload["slug"],
            title=event_payload.get("title") or event_payload["slug"],
            condition_id=market["conditionId"],
            start_ts=int(start_dt.timestamp()),
            end_ts=int(end_dt.timestamp()),
            up=OutcomeQuote(
                name="Up",
                token_id=up_token,
                last_trade=up_last_trade,
                gamma_bid=up_gamma_bid,
                gamma_ask=up_gamma_ask,
            ),
            down=OutcomeQuote(
                name="Down",
                token_id=down_token,
                last_trade=(1.0 - up_last_trade) if up_last_trade is not None else None,
                gamma_bid=(1.0 - up_gamma_ask) if up_gamma_ask is not None else None,
                gamma_ask=(1.0 - up_gamma_bid) if up_gamma_bid is not None else None,
            ),
            tick_size=format_tick_size(tick_response.get("minimum_tick_size")),
            fee_rate_bps=safe_int(fee_response.get("base_fee"), 0),
            neg_risk=bool(neg_risk_response.get("neg_risk", False)),
            order_min_size=safe_float(market.get("orderMinSize")),
            price_to_beat=price_to_beat,
            price_to_beat_source=price_to_beat_source,
        )

    def current_market(self) -> MarketContext:
        with self._lock:
            bucket = bucket_start(now_ts())
            if self._market is not None and self._current_bucket == bucket:
                return self._market

            current_slug = slug_for_bucket(bucket)
            previous_slug = slug_for_bucket(bucket - 300)

            current_payload = self._fetch_event_by_slug(current_slug)
            previous_payload: Optional[Dict[str, Any]]
            try:
                previous_payload = self._fetch_event_by_slug(previous_slug)
            except Exception:
                previous_payload = None

            self._market = self._extract_market_context(current_payload, previous_payload)
            self._current_bucket = bucket
            return self._market

    def _load_midpoint(self, token_id: str) -> Optional[float]:
        payload = self.http.get_json(f"{Config.CLOB_HOST}/midpoint", params={"token_id": token_id})
        return safe_float(payload.get("mid"))

    def _load_last_trades(self, token_ids: List[str]) -> Dict[str, Tuple[Optional[float], Optional[str]]]:
        payload = self.http.post_json(
            f"{Config.CLOB_HOST}/last-trades-prices",
            [{"token_id": token_id} for token_id in token_ids],
        )
        result: Dict[str, Tuple[Optional[float], Optional[str]]] = {}
        if not isinstance(payload, list):
            return result
        for item in payload:
            if not isinstance(item, dict):
                continue
            result[item.get("token_id", "")] = (safe_float(item.get("price")), item.get("side"))
        return result

    def _load_chainlink_reports(self) -> List[ChainlinkPoint]:
        payload = self.http.get_json(Config.CHAINLINK_LIVE_URL)
        nodes = (((payload or {}).get("data") or {}).get("liveStreamReports") or {}).get("nodes") or []
        reports: List[ChainlinkPoint] = []
        for node in nodes:
            valid_from = node.get("validFromTimestamp")
            price = node.get("price")
            if not valid_from or not price:
                continue
            timestamp = int(datetime.fromisoformat(valid_from.replace("Z", "+00:00")).timestamp())
            reports.append(
                ChainlinkPoint(
                    timestamp=timestamp,
                    price=decode_chainlink_price(price),
                    bid=decode_chainlink_price(node["bid"]) if node.get("bid") else None,
                    ask=decode_chainlink_price(node["ask"]) if node.get("ask") else None,
                )
            )
        reports.sort(key=lambda point: point.timestamp, reverse=True)
        return reports

    def _load_public_trades(self, market: MarketContext) -> List[Dict[str, Any]]:
        payload = self.http.get_json(
            f"{Config.DATA_API_BASE}/trades",
            params={"market": market.condition_id, "limit": 60},
        )
        return payload if isinstance(payload, list) else []

    def _load_positions(self, market: MarketContext) -> List[PositionView]:
        if not self.auth.user_address:
            return []

        payload = self.http.get_json(
            f"{Config.DATA_API_BASE}/positions",
            params={
                "user": self.auth.user_address,
                "market": market.condition_id,
                "limit": 10,
            },
        )
        if not isinstance(payload, list):
            return []

        quotes_by_asset = {
            market.up.token_id: market.up.display_price,
            market.down.token_id: market.down.display_price,
        }

        positions: List[PositionView] = []
        for item in payload:
            if not isinstance(item, dict):
                continue
            size = safe_float(item.get("size"), 0.0) or 0.0
            avg_price = safe_float(item.get("avgPrice"), 0.0) or 0.0
            asset = item.get("asset", "")
            mark = safe_float(item.get("curPrice"))
            if (mark is None or mark == 0.0) and quotes_by_asset.get(asset) is not None:
                mark = quotes_by_asset[asset]
            current_value = safe_float(item.get("currentValue"))
            if current_value in (None, 0.0) and mark is not None:
                current_value = size * mark
            cash_pnl = safe_float(item.get("cashPnl"))
            if cash_pnl is None and current_value is not None:
                cash_pnl = current_value - (size * avg_price)
            percent_pnl = safe_float(item.get("percentPnl"))
            if percent_pnl is None and cash_pnl is not None and size * avg_price > 0:
                percent_pnl = (cash_pnl / (size * avg_price)) * 100.0

            positions.append(
                PositionView(
                    outcome=item.get("outcome", asset),
                    asset=asset,
                    size=size,
                    avg_price=avg_price,
                    mark_price=mark,
                    current_value=current_value,
                    cash_pnl=cash_pnl,
                    percent_pnl=percent_pnl,
                    redeemable=bool(item.get("redeemable", False)),
                )
            )

        positions.sort(key=lambda pos: pos.outcome)
        return positions

    def _estimate_momentum(
        self,
        market: MarketContext,
        reports: List[ChainlinkPoint],
        trades: List[Dict[str, Any]],
    ) -> Tuple[Optional[float], Optional[float], Optional[float], List[str]]:
        if market.up.display_price is not None and market.down.display_price is not None:
            total = market.up.display_price + market.down.display_price
            market_prob_up = (
                market.up.display_price / total if total > 0 else 0.5
            )
        else:
            market_prob_up = None

        if not reports:
            neutral = market_prob_up * 100 if market_prob_up is not None else None
            if neutral is None:
                return None, None, None, []
            return neutral, 100.0 - neutral, market_prob_up, ["market pricing only"]

        current_price = reports[0].price
        price_to_beat = market.price_to_beat
        if price_to_beat is None:
            price_to_beat = nearest_price_at_or_after(reports, market.start_ts)

        window_prices = [report.price for report in reports[:60]]
        price_std = stddev(window_prices)
        volatility_scale = max(price_std, current_price * 0.0002, 4.0)

        distance_score = 0.5
        if price_to_beat is not None:
            distance_score = sigmoid((current_price - price_to_beat) / volatility_scale)

        price_15 = nearest_price_at_or_before(reports, now_ts() - 15)
        price_45 = nearest_price_at_or_before(reports, now_ts() - 45)
        trend_raw = 0.0
        if price_15 is not None:
            trend_raw += 0.65 * (current_price - price_15)
        if price_45 is not None:
            trend_raw += 0.35 * (current_price - price_45)
        trend_score = sigmoid(trend_raw / max(volatility_scale * 0.4, 2.0))

        persistence_score = 0.5
        if price_to_beat is not None:
            recent = reports[:30]
            if recent:
                above = sum(1 for report in recent if report.price >= price_to_beat)
                persistence_score = above / len(recent)

        flow_bull = 0.0
        flow_bear = 0.0
        cutoff = now_ts() - 60
        for trade in trades:
            timestamp = safe_int(trade.get("timestamp"), 0)
            if timestamp < cutoff:
                continue
            notional = (safe_float(trade.get("size"), 0.0) or 0.0) * (safe_float(trade.get("price"), 0.0) or 0.0)
            if notional <= 0:
                continue
            outcome = (trade.get("outcome") or "").lower()
            side = (trade.get("side") or "").upper()
            bullish_trade = (outcome == "up" and side == "BUY") or (outcome == "down" and side == "SELL")
            if bullish_trade:
                flow_bull += notional
            else:
                flow_bear += notional
        flow_score = flow_bull / (flow_bull + flow_bear) if (flow_bull + flow_bear) > 0 else 0.5

        market_score = market_prob_up if market_prob_up is not None else 0.5
        bullish_score = (
            (distance_score * 0.30)
            + (trend_score * 0.20)
            + (market_score * 0.25)
            + (flow_score * 0.15)
            + (persistence_score * 0.10)
        )
        bullish_pct = clamp(bullish_score * 100.0, 1.0, 99.0)
        bearish_pct = 100.0 - bullish_pct

        reason_candidates: List[Tuple[float, str]] = []
        if price_to_beat is not None:
            delta = current_price - price_to_beat
            direction = "above" if delta >= 0 else "below"
            reason_candidates.append((abs(distance_score - 0.5), f"price {direction} beat line"))
        reason_candidates.append((abs(trend_score - 0.5), "short-term trend up" if trend_score >= 0.5 else "short-term trend down"))
        reason_candidates.append((abs(market_score - 0.5), "UP token priced stronger" if market_score >= 0.5 else "DOWN token priced stronger"))
        if (flow_bull + flow_bear) > 0:
            reason_candidates.append((abs(flow_score - 0.5), "recent flow favors Up" if flow_score >= 0.5 else "recent flow favors Down"))
        if price_to_beat is not None:
            reason_candidates.append((abs(persistence_score - 0.5), "recent prints mostly above beat" if persistence_score >= 0.5 else "recent prints mostly below beat"))

        reason_candidates.sort(key=lambda item: item[0], reverse=True)
        reasons = [label for score, label in reason_candidates[:3] if score > 0.03]
        return bullish_pct, bearish_pct, market_prob_up, reasons

    def snapshot(self) -> Snapshot:
        market = self.current_market()

        market.up.midpoint = self._load_midpoint(market.up.token_id)
        market.down.midpoint = self._load_midpoint(market.down.token_id)

        last_trade_map = self._load_last_trades([market.up.token_id, market.down.token_id])
        market.up.last_trade = (last_trade_map.get(market.up.token_id) or (None, None))[0]
        market.down.last_trade = (last_trade_map.get(market.down.token_id) or (None, None))[0]

        reports = self._load_chainlink_reports()
        current_price = reports[0].price if reports else None

        if market.price_to_beat is None:
            market.price_to_beat = nearest_price_at_or_after(reports, market.start_ts)
            if market.price_to_beat is not None:
                market.price_to_beat_source = "chainlink_live"

        trades = self._load_public_trades(market)
        bullish_pct, bearish_pct, market_prob_up, reasons = self._estimate_momentum(market, reports, trades)

        positions = self._load_positions(market)

        return Snapshot(
            captured_at=time.time(),
            market=market,
            chainlink_reports=reports,
            current_price=current_price,
            price_to_beat=market.price_to_beat,
            market_prob_up=market_prob_up,
            bullish_pct=bullish_pct,
            bearish_pct=bearish_pct,
            momentum_reasons=reasons,
            positions=positions,
            trades=trades,
        )


class Trader:
    def __init__(self, http: CurlJsonClient, auth: AuthContext):
        self.http = http
        self.auth = auth

    def _post_fak_market_order(
        self,
        token_id: str,
        side: str,
        amount: float,
    ) -> Dict[str, Any]:
        if self.auth.client is None:
            raise AppError("Trading is disabled because PK is not configured")

        self.auth.ensure_api_creds()
        order_args = MarketOrderArgs(
            token_id=token_id,
            amount=amount,
            side=side,
        )
        try:
            signed = self.auth.client.create_market_order(order_args)
            response = self.auth.client.post_order(signed, orderType=OrderType.FAK)
        except Exception as exc:
            message = str(exc).lower()
            if "no orders found to match" in message or "no match" in message:
                raise AppError("No immediate liquidity to fill this FAK order right now") from exc
            if "401" not in message and "unauthorized api key" not in message:
                raise AppError(str(exc)) from exc

            self.auth.ensure_api_creds(force_refresh=True)
            signed = self.auth.client.create_market_order(order_args)
            response = self.auth.client.post_order(signed, orderType=OrderType.FAK)
        if not isinstance(response, dict):
            raise AppError("Unexpected order response")
        return response

    def buy_dollars(self, market: MarketContext, outcome: str, amount_usd: float) -> str:
        if amount_usd <= 0:
            raise AppError("Buy amount must be greater than zero")
        quote = market.up if outcome == "Up" else market.down
        response = self._post_fak_market_order(
            quote.token_id,
            BUY,
            amount_usd,
        )
        return (
            f"Bought {outcome} for {format_usd(amount_usd)} as FAK market order | "
            f"{response.get('success', 'posted')}"
        )

    def sell_shares(self, market: MarketContext, outcome: str, shares: float) -> str:
        if shares <= 0:
            raise AppError("Sell size must be greater than zero")
        quote = market.up if outcome == "Up" else market.down
        response = self._post_fak_market_order(
            quote.token_id,
            SELL,
            shares,
        )
        return (
            f"Sold {shares:.2f} {outcome} shares as FAK market order | "
            f"{response.get('success', 'posted')}"
        )


class CommandParser:
    @staticmethod
    def parse(raw: str) -> Tuple[str, Dict[str, Any]]:
        command = raw.strip().lower()
        if not command:
            raise AppError("Empty command")

        if command in {"q", "quit", "exit"}:
            return "quit", {}
        if command in {"r", "refresh"}:
            return "refresh", {}
        if command in {"help", "?", "h"}:
            return "help", {}

        match = re.fullmatch(r"([ud])(\d+(?:\.\d+)?)", command)
        if match:
            outcome = "Up" if match.group(1) == "u" else "Down"
            amount_usd = float(match.group(2))
            return "buy", {"outcome": outcome, "amount_usd": amount_usd}

        match = re.fullmatch(r"s([ud])(all|\d+(?:\.\d+)?)", command)
        if match:
            outcome = "Up" if match.group(1) == "u" else "Down"
            amount = match.group(2)
            if amount == "all":
                return "sell_all", {"outcome": outcome}
            return "sell", {"outcome": outcome, "shares": float(amount)}

        raise AppError(f"Unknown command: {raw}")


class SharedState:
    def __init__(self):
        self.lock = threading.Lock()
        self.snapshot: Optional[Snapshot] = None
        self.last_error: Optional[str] = None
        self.status: str = "Starting..."
        self.status_is_error: bool = False
        self.status_at: float = time.time()

    def update_snapshot(self, snapshot: Snapshot) -> None:
        with self.lock:
            self.snapshot = snapshot
            self.last_error = None

    def mutate_snapshot(self, mutator) -> bool:
        with self.lock:
            if self.snapshot is None:
                return False
            mutator(self.snapshot)
            return True

    def set_status(self, message: str, is_error: bool = False) -> None:
        with self.lock:
            self.status = message
            self.status_is_error = is_error
            self.status_at = time.time()
            if is_error:
                self.last_error = message

    def read(self) -> Tuple[Optional[Snapshot], Optional[str], str, bool, float]:
        with self.lock:
            return (
                self.snapshot,
                self.last_error,
                self.status,
                self.status_is_error,
                self.status_at,
            )


class App:
    def __init__(self, once: bool = False):
        self.http = CurlJsonClient()
        self.auth = AuthContext(self.http)
        self.engine = MarketEngine(self.http, self.auth)
        self.trader = Trader(self.http, self.auth)
        self.state = SharedState()
        self.stop_event = threading.Event()
        self.force_refresh = threading.Event()
        self.command_queue: "queue.Queue[str]" = queue.Queue()
        self.once = once
        self.streams_enabled = create_connection is not None
        self._seed_lock = threading.Lock()
        self._cex_seed_loaded = False

    def _fresh_cex_feeds(self, snapshot: Snapshot) -> List[CexVenueQuote]:
        cutoff = time.time() - Config.CEX_STALE_SECONDS
        feeds = []
        for feed in snapshot.cex_feeds.values():
            if feed.price is None or feed.updated_at is None or feed.updated_at < cutoff:
                continue
            feeds.append(feed)
        feeds.sort(key=lambda item: item.updated_at or 0.0, reverse=True)
        return feeds

    def _composite_cex_price(self, snapshot: Snapshot) -> Optional[float]:
        fresh = self._fresh_cex_feeds(snapshot)
        prices = sorted(feed.price for feed in fresh if feed.price is not None)
        if not prices:
            return None
        if len(prices) == 1:
            return prices[0]
        return sum(prices) / len(prices)

    def _build_cex_series(
        self,
        snapshot: Snapshot,
        lookback_seconds: int,
    ) -> List[Tuple[float, float]]:
        cutoff = time.time() - lookback_seconds
        buckets: Dict[int, Tuple[float, float]] = {}
        for point in snapshot.cex_points:
            if point.timestamp < cutoff:
                continue
            key = int(point.timestamp)
            existing = buckets.get(key)
            if existing is None or point.timestamp > existing[0]:
                buckets[key] = (point.timestamp, point.price)
        series = [(float(key), value[1]) for key, value in sorted(buckets.items())]
        if not series and snapshot.cex_price is not None:
            return [(time.time(), snapshot.cex_price)]
        return series

    def _recent_polymarket_volume_usd(self, snapshot: Snapshot, lookback_seconds: int = 60) -> float:
        cutoff = now_ts() - lookback_seconds
        total = 0.0
        for trade in snapshot.trades:
            if safe_int(trade.get("timestamp"), 0) < cutoff:
                continue
            size = safe_float(trade.get("size"), 0.0) or 0.0
            price = safe_float(trade.get("price"), 0.0) or 0.0
            total += size * price
        return total

    def _build_cex_candles(
        self,
        snapshot: Snapshot,
        candle_seconds: int,
        lookback_seconds: int,
    ) -> List[CexCandle]:
        cutoff = time.time() - lookback_seconds
        candles: Dict[int, CexCandle] = {}
        for point in sorted(snapshot.cex_points, key=lambda item: item.timestamp):
            if point.timestamp < cutoff:
                continue
            bucket = int(point.timestamp // candle_seconds) * candle_seconds
            candle = candles.get(bucket)
            point_notional = point.notional or 0.0
            if candle is None:
                candles[bucket] = CexCandle(
                    start_ts=bucket,
                    open=point.price,
                    high=point.price,
                    low=point.price,
                    close=point.price,
                    volume=point_notional,
                )
                continue
            candle.high = max(candle.high, point.price)
            candle.low = min(candle.low, point.price)
            candle.close = point.price
            candle.volume += point_notional
        return [candles[key] for key in sorted(candles)]

    def _build_tick_trend_buckets(
        self,
        snapshot: Snapshot,
        bucket_seconds: int,
        lookback_seconds: int = 24,
    ) -> List[Tuple[int, float]]:
        series = self._build_cex_series(snapshot, lookback_seconds)
        buckets: Dict[int, Tuple[float, float]] = {}
        for timestamp, price in series:
            bucket = int(timestamp // bucket_seconds) * bucket_seconds
            buckets[bucket] = (timestamp, price)
        return [(bucket, buckets[bucket][1]) for bucket in sorted(buckets)]

    def _load_binance_seed_points(self) -> List[CexPoint]:
        payload = self.http.get_json(
            f"{Config.BINANCE_REST_BASE}/api/v3/klines",
            params={
                "symbol": "BTCUSDT",
                "interval": "1m",
                "limit": Config.BINANCE_KLINE_LIMIT,
            },
        )
        if not isinstance(payload, list):
            return []

        now_seconds = time.time()
        seed_points: List[CexPoint] = []
        for row in payload:
            if not isinstance(row, list) or len(row) < 8:
                continue
            open_time = safe_int(row[0], 0) // 1000
            open_price = safe_float(row[1])
            high_price = safe_float(row[2])
            low_price = safe_float(row[3])
            close_price = safe_float(row[4])
            quote_volume = safe_float(row[7], 0.0) or 0.0
            if (
                open_time <= 0
                or open_price is None
                or high_price is None
                or low_price is None
                or close_price is None
            ):
                continue
            staged_points = [
                (open_time + 1, open_price),
                (open_time + 20, high_price),
                (open_time + 40, low_price),
                (open_time + 59, close_price),
            ]
            share_notional = quote_volume / max(1, len(staged_points))
            for timestamp, price in staged_points:
                if timestamp > now_seconds:
                    continue
                seed_points.append(
                    CexPoint(
                        timestamp=float(timestamp),
                        price=price,
                        venue="binance-seed",
                        size=None,
                        notional=share_notional,
                    )
                )
        seed_points.sort(key=lambda item: item.timestamp, reverse=True)
        return seed_points[: Config.MAX_CEX_POINTS]

    def _seed_cex_history_if_needed(self, snapshot: Snapshot) -> None:
        if self._cex_seed_loaded or len(snapshot.cex_points) >= (Config.ALPHA_TECH_MIN_CANDLES * 2):
            return
        with self._seed_lock:
            if self._cex_seed_loaded or len(snapshot.cex_points) >= (Config.ALPHA_TECH_MIN_CANDLES * 2):
                return
            try:
                seed_points = self._load_binance_seed_points()
            except Exception:
                self._cex_seed_loaded = True
                return

            if seed_points:
                merged = list(snapshot.cex_points)
                seen_seconds = {int(point.timestamp) for point in merged}
                for point in seed_points:
                    second_key = int(point.timestamp)
                    if second_key in seen_seconds:
                        continue
                    merged.append(point)
                    seen_seconds.add(second_key)
                snapshot.cex_points = merged
            self._cex_seed_loaded = True

    def _alpha_market_setup(
        self,
        snapshot: Snapshot,
        fair_prob_up: float,
    ) -> Optional[Dict[str, float]]:
        up_market_price = snapshot.market.up.gamma_ask
        if up_market_price is None:
            up_market_price = snapshot.market.up.buy_reference() or snapshot.market.up.display_price
        down_market_price = snapshot.market.down.gamma_ask
        if down_market_price is None:
            down_market_price = snapshot.market.down.buy_reference() or snapshot.market.down.display_price
        if up_market_price is None or down_market_price is None:
            return None

        fee_drag = clamp(snapshot.market.fee_rate_bps / 10000.0, 0.0, 0.03)
        up_edge = fair_prob_up - up_market_price - fee_drag
        down_edge = (1.0 - fair_prob_up) - down_market_price - fee_drag
        choose_up = up_edge >= down_edge
        fair_price = fair_prob_up if choose_up else (1.0 - fair_prob_up)
        market_price = up_market_price if choose_up else down_market_price
        net_edge = up_edge if choose_up else down_edge

        return {
            "up_market_price": up_market_price,
            "down_market_price": down_market_price,
            "up_edge": up_edge,
            "down_edge": down_edge,
            "fair_price": fair_price,
            "market_price": market_price,
            "net_edge": net_edge,
            "choose_up": 1.0 if choose_up else 0.0,
            "fee_drag": fee_drag,
        }

    def _nearest_series_price(
        self,
        series: List[Tuple[float, float]],
        target_ts: float,
        prefer_before: bool,
    ) -> Optional[float]:
        candidate: Optional[float] = None
        if prefer_before:
            for timestamp, price in series:
                if timestamp <= target_ts:
                    candidate = price
                else:
                    break
            return candidate

        for timestamp, price in series:
            if timestamp >= target_ts:
                return price
        return None

    def _minute_tape_segments(self, snapshot: Snapshot) -> StyledTextLine:
        series = self._build_cex_series(snapshot, Config.ALPHA_HISTORY_SECONDS)
        segments: StyledTextLine = [("dim", "Minute tape  : ")]
        market_start = snapshot.market.start_ts
        now_seconds = time.time()

        for minute_index in range(5):
            minute_start = market_start + (minute_index * 60)
            minute_end = min(snapshot.market.end_ts, minute_start + 60)
            minute_label = f"{minute_index + 1}m "
            minute_style = "dim"
            symbol = "○"
            symbol_style = "dim"

            if now_seconds >= minute_start:
                minute_style = "label"
                cutoff = min(now_seconds, float(minute_end))
                prices_in_minute = [
                    price
                    for timestamp, price in series
                    if minute_start <= timestamp <= cutoff
                ]
                open_price = prices_in_minute[0] if prices_in_minute else self._nearest_series_price(
                    series,
                    float(minute_start),
                    prefer_before=True,
                )
                close_price = prices_in_minute[-1] if prices_in_minute else self._nearest_series_price(
                    series,
                    cutoff,
                    prefer_before=True,
                )
                if open_price is not None and close_price is not None and open_price > 0:
                    delta_pct = ((close_price - open_price) / open_price) * 100.0
                    magnitude = abs(delta_pct)
                    if magnitude < 0.004:
                        strength = "weak"
                    elif magnitude < 0.015:
                        strength = "medium"
                    else:
                        strength = "strong"
                    if delta_pct > 0:
                        symbol = "●"
                        symbol_style = f"dot_up_{strength}"
                    elif delta_pct < 0:
                        symbol = "●"
                        symbol_style = f"dot_down_{strength}"
                    else:
                        symbol = "◌"
                        symbol_style = "dim"

            segments.append((minute_style, minute_label))
            segments.append((symbol_style, f"{symbol}  "))

        return segments

    def _build_last_second_momentum_alpha(self, snapshot: Snapshot) -> AlphaIdea:
        name = "Last-Second Momentum Arb"
        remaining = max(0, snapshot.market.end_ts - now_ts())
        if snapshot.price_to_beat is None:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                status="Need a live price-to-beat before the model can arm",
            )

        fresh_feeds = self._fresh_cex_feeds(snapshot)
        if not fresh_feeds:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                status="Waiting for fresh Binance/Coinbase BTC ticks",
            )

        series = self._build_cex_series(snapshot, Config.ALPHA_HISTORY_SECONDS)
        if len(series) < 12:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                status="CEX tape is warming up",
                reasons=[f"{len(series)}s of composite history collected"],
            )

        cex_price = snapshot.cex_price or series[-1][1]
        if cex_price <= 0:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                status="Live CEX price is unavailable",
            )

        latest_ts = series[-1][0]
        drift_cutoff = latest_ts - Config.ALPHA_DRIFT_LOOKBACK_SECONDS
        vol_cutoff = latest_ts - Config.ALPHA_VOL_LOOKBACK_SECONDS
        drift_returns: List[float] = []
        vol_returns: List[float] = []
        atr_samples: List[float] = []

        for previous, current in zip(series, series[1:]):
            prev_ts, prev_price = previous
            curr_ts, curr_price = current
            if prev_price <= 0 or curr_price <= 0 or curr_ts <= prev_ts:
                continue
            step_seconds = max(1.0, curr_ts - prev_ts)
            log_return = math.log(curr_price / prev_price) / step_seconds
            atr_ratio = abs(curr_price - prev_price) / prev_price / step_seconds
            if curr_ts >= vol_cutoff:
                vol_returns.append(log_return)
                atr_samples.append(atr_ratio)
            if curr_ts >= drift_cutoff:
                drift_returns.append(log_return)

        if len(vol_returns) < 8:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                status="Need a bit more live CEX variance before pricing the edge",
            )

        mu = mean(drift_returns or vol_returns)
        sigma = max(
            stddev(vol_returns),
            mean(atr_samples) * 1.25,
            1e-6,
        )
        mu = clamp(mu, -0.0015, 0.0015)
        sigma = clamp(sigma, 0.00002, 0.02)

        horizon_seconds = max(float(remaining), 1.0)
        beat_price = snapshot.price_to_beat
        if beat_price is None or beat_price <= 0:
            return AlphaIdea(name=name, stance="WAIT", status="Beat line is not ready")

        vol_term = sigma * math.sqrt(horizon_seconds)
        if vol_term <= 1e-9:
            closed_form_up = 1.0 if cex_price >= beat_price else 0.0
        else:
            z_score = (
                math.log(beat_price / cex_price)
                - ((mu - (0.5 * sigma * sigma)) * horizon_seconds)
            ) / vol_term
            closed_form_up = 1.0 - normal_cdf(z_score)

        monte_carlo_up = closed_form_up
        if remaining <= Config.ALPHA_MONITOR_WINDOW_SECONDS:
            rng_seed = int(latest_ts) ^ snapshot.market.end_ts ^ len(series)
            rng = random.Random(rng_seed)
            hits = 0
            drift_component = (mu - (0.5 * sigma * sigma)) * horizon_seconds
            shock_scale = sigma * math.sqrt(horizon_seconds)
            for _ in range(max(1, Config.ALPHA_MONTE_CARLO_PATHS)):
                shock = rng.gauss(0.0, 1.0)
                terminal = cex_price * math.exp(drift_component + (shock_scale * shock))
                if terminal >= beat_price:
                    hits += 1
            monte_carlo_up = hits / max(1, Config.ALPHA_MONTE_CARLO_PATHS)

        fair_prob_up = clamp((closed_form_up * 0.55) + (monte_carlo_up * 0.45), 0.01, 0.99)
        alpha_setup = self._alpha_market_setup(snapshot, fair_prob_up)
        if alpha_setup is None:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                fair_prob_up=fair_prob_up,
                market_prob_up=snapshot.market_prob_up,
                status="Need both Up/Down live asks before comparing fair value",
            )

        agreement = 1.0 - abs(closed_form_up - monte_carlo_up)
        confidence = clamp(
            ((alpha_setup["fair_price"] * 0.70) + (agreement * 0.30))
            * 100.0,
            1.0,
            99.0,
        )

        venue_names = "/".join(feed.venue.title() for feed in fresh_feeds)
        venue_prices = [feed.price for feed in fresh_feeds if feed.price is not None]
        venue_dispersion = 0.0
        if len(venue_prices) >= 2 and cex_price > 0:
            venue_dispersion = ((max(venue_prices) - min(venue_prices)) / cex_price) * 10000.0
        pm_volume_60s = self._recent_polymarket_volume_usd(snapshot, 60)

        reasons = [
            f"CEX {format_usd(cex_price, 2)} vs beat {format_usd(beat_price, 2)}",
            f"fair Up {format_prob(fair_prob_up)} | MC {format_prob(monte_carlo_up)} | PM Up {format_prob(snapshot.market_prob_up)}",
            f"{venue_names} live | PM vol {format_usd(pm_volume_60s)} / 60s | venue spread {venue_dispersion:.1f} bps",
        ]

        if remaining > Config.ALPHA_ACTIVE_WINDOW_SECONDS:
            return AlphaIdea(
                name=name,
                stance="WATCH",
                confidence_pct=confidence,
                fair_price=alpha_setup["fair_price"],
                market_price=alpha_setup["market_price"],
                net_edge=alpha_setup["net_edge"],
                fair_prob_up=fair_prob_up,
                market_prob_up=snapshot.market_prob_up,
                status=f"Monitoring now, but only act inside the final {Config.ALPHA_ACTIVE_WINDOW_SECONDS}s",
                reasons=reasons,
            )

        if remaining < Config.ALPHA_MIN_SECONDS_REMAINING:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                confidence_pct=confidence,
                fair_price=alpha_setup["fair_price"],
                market_price=alpha_setup["market_price"],
                net_edge=alpha_setup["net_edge"],
                fair_prob_up=fair_prob_up,
                market_prob_up=snapshot.market_prob_up,
                status=f"Too close to expiry ({remaining}s left) for clean execution",
                reasons=reasons,
            )

        if pm_volume_60s < Config.ALPHA_MIN_VOLUME_USD:
            return AlphaIdea(
                name=name,
                stance="SKIP",
                confidence_pct=confidence,
                fair_price=alpha_setup["fair_price"],
                market_price=alpha_setup["market_price"],
                net_edge=alpha_setup["net_edge"],
                fair_prob_up=fair_prob_up,
                market_prob_up=snapshot.market_prob_up,
                status=(
                    f"Skip: only {format_usd(pm_volume_60s)} traded in the last 60s "
                    f"(need {format_usd(Config.ALPHA_MIN_VOLUME_USD)})"
                ),
                reasons=reasons,
            )

        if alpha_setup["net_edge"] < Config.ALPHA_MIN_EDGE:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                confidence_pct=confidence,
                fair_price=alpha_setup["fair_price"],
                market_price=alpha_setup["market_price"],
                net_edge=alpha_setup["net_edge"],
                fair_prob_up=fair_prob_up,
                market_prob_up=snapshot.market_prob_up,
                status=(
                    f"Wait: net edge {format_prob(alpha_setup['net_edge'])} is below the "
                    f"{format_prob(Config.ALPHA_MIN_EDGE)} trigger"
                ),
                reasons=reasons,
            )

        stance = "BUY UP" if alpha_setup["choose_up"] >= 0.5 else "BUY DOWN"
        return AlphaIdea(
            name=name,
            stance=stance,
            confidence_pct=confidence,
            fair_price=alpha_setup["fair_price"],
            market_price=alpha_setup["market_price"],
            net_edge=alpha_setup["net_edge"],
            fair_prob_up=fair_prob_up,
            market_prob_up=snapshot.market_prob_up,
            status=f"Active now with {remaining}s left",
            reasons=reasons,
        )

    def _build_weighted_technical_alpha(self, snapshot: Snapshot) -> AlphaIdea:
        name = "Composite Tech + Delta"
        remaining = max(0, snapshot.market.end_ts - now_ts())
        beat_price = snapshot.price_to_beat
        if beat_price is None or beat_price <= 0:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                status="Need the live window-open price before scoring",
            )

        fresh_feeds = self._fresh_cex_feeds(snapshot)
        if not fresh_feeds:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                status="Waiting for fresh Binance/Coinbase BTC ticks",
            )

        candle_lookback = max(
            Config.ALPHA_HISTORY_SECONDS,
            Config.ALPHA_TECH_MIN_CANDLES * Config.ALPHA_TECH_CANDLE_SECONDS,
        )
        candles = self._build_cex_candles(
            snapshot,
            Config.ALPHA_TECH_CANDLE_SECONDS,
            candle_lookback,
        )
        if len(candles) < Config.ALPHA_TECH_MIN_CANDLES:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                status=f"Seeding 1m candles ({len(candles)}/{Config.ALPHA_TECH_MIN_CANDLES})",
            )

        current_price = snapshot.cex_price or candles[-1].close
        if current_price is None or current_price <= 0:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                status="Composite CEX price is unavailable",
            )

        closes = [candle.close for candle in candles]
        ema9 = ema(closes, 9)
        ema21 = ema(closes, 21)
        rsi14 = rsi(closes, 14)
        if ema9 is None or ema21 is None or rsi14 is None or len(candles) < 3:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                status="Need full EMA/RSI history before scoring",
            )

        latest_candle = candles[-1]
        prior_candle = candles[-2]
        third_candle = candles[-3]

        window_delta = (current_price - beat_price) / beat_price
        window_component = 6.0 * clamp(window_delta / 0.00006, -1.0, 1.0)

        latest_move = ((latest_candle.close - latest_candle.open) / latest_candle.open) if latest_candle.open else 0.0
        prior_move = ((prior_candle.close - prior_candle.open) / prior_candle.open) if prior_candle.open else 0.0
        third_move = ((third_candle.close - third_candle.open) / third_candle.open) if third_candle.open else 0.0
        micro_component = 2.0 * clamp(
            mean(
                [
                    clamp(prior_move / 0.00035, -1.0, 1.0),
                    clamp(latest_move / 0.00035, -1.0, 1.0),
                ]
            ),
            -1.0,
            1.0,
        )

        acceleration_component = 1.5 * clamp(
            (latest_move - third_move) / 0.00030,
            -1.0,
            1.0,
        )

        ema_component = 1.0 * clamp(
            ((ema9 - ema21) / current_price) / 0.00030,
            -1.0,
            1.0,
        )

        rsi_component = 0.0
        if rsi14 >= 75.0:
            rsi_component = 1.5 * clamp((rsi14 - 75.0) / 15.0, 0.0, 1.0)
        elif rsi14 <= 25.0:
            rsi_component = -1.5 * clamp((25.0 - rsi14) / 15.0, 0.0, 1.0)

        baseline_volumes = [candle.volume for candle in candles[-6:-1] if candle.volume > 0]
        baseline_volume = mean(baseline_volumes)
        volume_ratio = (latest_candle.volume / baseline_volume) if baseline_volume > 0 else 1.0
        volume_direction = sign(latest_move if abs(latest_move) > 1e-9 else window_delta)
        volume_component = 0.0
        if baseline_volume > 0 and volume_ratio > 1.1 and volume_direction != 0:
            volume_component = 1.0 * volume_direction * clamp((volume_ratio - 1.1) / 1.2, 0.0, 1.0)

        tick_buckets = self._build_tick_trend_buckets(
            snapshot,
            Config.ALPHA_TECH_TICK_BUCKET_SECONDS,
            lookback_seconds=20,
        )
        tick_component = 0.0
        if len(tick_buckets) >= 5:
            deltas: List[float] = []
            for (_, previous_price), (_, current_bucket_price) in zip(tick_buckets, tick_buckets[1:]):
                if previous_price <= 0:
                    continue
                deltas.append((current_bucket_price - previous_price) / previous_price)
            if deltas:
                consistency = sum(sign(delta) for delta in deltas) / len(deltas)
                net_tick_move = (tick_buckets[-1][1] - tick_buckets[0][1]) / tick_buckets[0][1]
                tick_component = 2.0 * clamp(
                    (consistency * 0.65) + (clamp(net_tick_move / 0.00012, -1.0, 1.0) * 0.35),
                    -1.0,
                    1.0,
                )

        total_score = (
            window_component
            + micro_component
            + acceleration_component
            + ema_component
            + rsi_component
            + volume_component
            + tick_component
        )
        max_score = 15.0
        normalized_score = clamp(total_score / max_score, -1.0, 1.0)
        fair_prob_up = clamp(sigmoid(normalized_score * 3.2), 0.02, 0.98)
        confidence = clamp(abs(normalized_score) * 100.0, 1.0, 99.0)

        alpha_setup = self._alpha_market_setup(snapshot, fair_prob_up)
        if alpha_setup is None:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                confidence_pct=confidence,
                fair_prob_up=fair_prob_up,
                market_prob_up=snapshot.market_prob_up,
                status="Need both Up/Down live asks before comparing fair value",
            )

        pm_volume_60s = self._recent_polymarket_volume_usd(snapshot, 60)
        reason_summary = (
            f"score {total_score:+.1f}/{max_score:.1f}"
            f" | win {window_component:+.1f}"
            f" | tick {tick_component:+.1f}"
            f" | micro {micro_component:+.1f}"
        )
        indicator_summary = (
            f"delta {window_delta * 100:.3f}%"
            f" | EMA9/21 {((ema9 - ema21) / current_price) * 100:.3f}%"
            f" | RSI {rsi14:.0f}"
            f" | vol {volume_ratio:.2f}x"
        )
        pricing_summary = (
            f"fair Up {format_prob(fair_prob_up)} | PM Up {format_prob(snapshot.market_prob_up)}"
            f" | PM vol {format_usd(pm_volume_60s)} / 60s"
        )
        reasons = [reason_summary, indicator_summary, pricing_summary]

        if remaining > Config.ALPHA_TECH_ACTIVE_WINDOW_SECONDS:
            return AlphaIdea(
                name=name,
                stance="WATCH",
                confidence_pct=confidence,
                fair_price=alpha_setup["fair_price"],
                market_price=alpha_setup["market_price"],
                net_edge=alpha_setup["net_edge"],
                fair_prob_up=fair_prob_up,
                market_prob_up=snapshot.market_prob_up,
                status=f"Armed, but only fire inside the final {Config.ALPHA_TECH_ACTIVE_WINDOW_SECONDS}s",
                reasons=reasons,
            )

        if remaining < Config.ALPHA_MIN_SECONDS_REMAINING:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                confidence_pct=confidence,
                fair_price=alpha_setup["fair_price"],
                market_price=alpha_setup["market_price"],
                net_edge=alpha_setup["net_edge"],
                fair_prob_up=fair_prob_up,
                market_prob_up=snapshot.market_prob_up,
                status=f"Too close to expiry ({remaining}s left) for clean execution",
                reasons=reasons,
            )

        if pm_volume_60s < Config.ALPHA_MIN_VOLUME_USD:
            return AlphaIdea(
                name=name,
                stance="SKIP",
                confidence_pct=confidence,
                fair_price=alpha_setup["fair_price"],
                market_price=alpha_setup["market_price"],
                net_edge=alpha_setup["net_edge"],
                fair_prob_up=fair_prob_up,
                market_prob_up=snapshot.market_prob_up,
                status=(
                    f"Skip: only {format_usd(pm_volume_60s)} traded in the last 60s "
                    f"(need {format_usd(Config.ALPHA_MIN_VOLUME_USD)})"
                ),
                reasons=reasons,
            )

        if alpha_setup["net_edge"] < Config.ALPHA_TECH_MIN_EDGE:
            return AlphaIdea(
                name=name,
                stance="WAIT",
                confidence_pct=confidence,
                fair_price=alpha_setup["fair_price"],
                market_price=alpha_setup["market_price"],
                net_edge=alpha_setup["net_edge"],
                fair_prob_up=fair_prob_up,
                market_prob_up=snapshot.market_prob_up,
                status=(
                    f"Wait: net edge {format_prob(alpha_setup['net_edge'])} is below the "
                    f"{format_prob(Config.ALPHA_TECH_MIN_EDGE)} trigger"
                ),
                reasons=reasons,
            )

        stance = "BUY UP" if alpha_setup["choose_up"] >= 0.5 else "BUY DOWN"
        return AlphaIdea(
            name=name,
            stance=stance,
            confidence_pct=confidence,
            fair_price=alpha_setup["fair_price"],
            market_price=alpha_setup["market_price"],
            net_edge=alpha_setup["net_edge"],
            fair_prob_up=fair_prob_up,
            market_prob_up=snapshot.market_prob_up,
            status=f"Active now with {remaining}s left",
            reasons=reasons,
        )

    def _carry_forward_quote(self, source: OutcomeQuote, target: OutcomeQuote) -> None:
        if source.midpoint is not None:
            target.midpoint = source.midpoint
        if source.last_trade is not None:
            target.last_trade = source.last_trade
        if source.gamma_bid is not None:
            target.gamma_bid = source.gamma_bid
        if source.gamma_ask is not None:
            target.gamma_ask = source.gamma_ask
        if source.best_bid_size is not None:
            target.best_bid_size = source.best_bid_size
        if source.best_ask_size is not None:
            target.best_ask_size = source.best_ask_size
        target.book_bids = dict(source.book_bids)
        target.book_asks = dict(source.book_asks)

    def _merge_live_snapshot(
        self,
        previous: Optional[Snapshot],
        current: Snapshot,
    ) -> Snapshot:
        if previous is None:
            return current

        current.btc_stream_at = previous.btc_stream_at
        current.market_stream_at = previous.market_stream_at
        current.binance_stream_at = previous.binance_stream_at
        current.coinbase_stream_at = previous.coinbase_stream_at
        current.cex_feeds = {
            venue: CexVenueQuote(
                venue=feed.venue,
                price=feed.price,
                size=feed.size,
                bid=feed.bid,
                ask=feed.ask,
                updated_at=feed.updated_at,
                venue_timestamp=feed.venue_timestamp,
            )
            for venue, feed in previous.cex_feeds.items()
        }
        current.cex_points = list(previous.cex_points)
        current.cex_price = previous.cex_price

        report_map: Dict[int, ChainlinkPoint] = {}
        for report in current.chainlink_reports + previous.chainlink_reports:
            report_map[report.timestamp] = report
        current.chainlink_reports = list(report_map.values())

        if previous.market.condition_id == current.market.condition_id:
            self._carry_forward_quote(previous.market.up, current.market.up)
            self._carry_forward_quote(previous.market.down, current.market.down)

            seen = set()
            merged_trades: List[Dict[str, Any]] = []
            for trade in current.trades + previous.trades:
                key = (
                    trade.get("asset"),
                    trade.get("timestamp"),
                    trade.get("price"),
                    trade.get("size"),
                    trade.get("side"),
                )
                if key in seen:
                    continue
                seen.add(key)
                merged_trades.append(trade)
            current.trades = merged_trades

        return current

    def _recompute_snapshot_view(self, snapshot: Snapshot) -> None:
        self._seed_cex_history_if_needed(snapshot)
        snapshot.chainlink_reports.sort(key=lambda point: point.timestamp, reverse=True)
        snapshot.chainlink_reports = snapshot.chainlink_reports[: Config.MAX_STREAM_POINTS]
        snapshot.trades.sort(key=lambda trade: safe_int(trade.get("timestamp"), 0), reverse=True)
        snapshot.trades = snapshot.trades[: Config.MAX_STREAM_TRADES]
        snapshot.cex_points.sort(key=lambda point: point.timestamp, reverse=True)
        cutoff = time.time() - Config.ALPHA_HISTORY_SECONDS
        snapshot.cex_points = [
            point for point in snapshot.cex_points
            if point.timestamp >= cutoff
        ][: Config.MAX_CEX_POINTS]
        snapshot.cex_price = self._composite_cex_price(snapshot)

        snapshot.current_price = snapshot.chainlink_reports[0].price if snapshot.chainlink_reports else None
        if snapshot.market.price_to_beat is None:
            snapshot.market.price_to_beat = nearest_price_at_or_after(
                snapshot.chainlink_reports,
                snapshot.market.start_ts,
            )
        snapshot.price_to_beat = snapshot.market.price_to_beat

        bullish_pct, bearish_pct, market_prob_up, reasons = self.engine._estimate_momentum(
            snapshot.market,
            snapshot.chainlink_reports,
            snapshot.trades,
        )
        snapshot.bullish_pct = bullish_pct
        snapshot.bearish_pct = bearish_pct
        snapshot.market_prob_up = market_prob_up
        snapshot.momentum_reasons = reasons

        quotes_by_asset = {
            snapshot.market.up.token_id: snapshot.market.up.display_price,
            snapshot.market.down.token_id: snapshot.market.down.display_price,
        }
        for pos in snapshot.positions:
            mark = quotes_by_asset.get(pos.asset)
            if mark is not None:
                pos.mark_price = mark
                pos.current_value = pos.size * mark
                pos.cash_pnl = pos.current_value - (pos.size * pos.avg_price)
                if pos.size * pos.avg_price > 0:
                    pos.percent_pnl = (pos.cash_pnl / (pos.size * pos.avg_price)) * 100.0

        snapshot.alpha_ideas = [
            self._build_weighted_technical_alpha(snapshot),
            self._build_last_second_momentum_alpha(snapshot),
        ]

    def _apply_btc_stream_update(self, price: float, timestamp_ms: int) -> None:
        point = ChainlinkPoint(timestamp=max(1, timestamp_ms // 1000), price=price)

        def mutator(snapshot: Snapshot) -> None:
            snapshot.chainlink_reports = [
                existing
                for existing in snapshot.chainlink_reports
                if existing.timestamp != point.timestamp
            ]
            snapshot.chainlink_reports.insert(0, point)
            snapshot.btc_stream_at = time.time()
            self._recompute_snapshot_view(snapshot)

        self.state.mutate_snapshot(mutator)

    def _apply_cex_stream_update(
        self,
        venue: str,
        price: float,
        size: Optional[float],
        venue_timestamp: Optional[float],
        bid: Optional[float] = None,
        ask: Optional[float] = None,
    ) -> None:
        event_time = venue_timestamp if venue_timestamp is not None else time.time()

        def mutator(snapshot: Snapshot) -> None:
            feed = snapshot.cex_feeds.get(venue)
            if feed is None:
                feed = CexVenueQuote(venue=venue)
                snapshot.cex_feeds[venue] = feed

            feed.price = price
            feed.size = size
            feed.bid = bid
            feed.ask = ask
            feed.updated_at = time.time()
            feed.venue_timestamp = event_time

            if venue == "binance":
                snapshot.binance_stream_at = feed.updated_at
            elif venue == "coinbase":
                snapshot.coinbase_stream_at = feed.updated_at

            composite = self._composite_cex_price(snapshot)
            if composite is not None:
                second_key = int(event_time)
                point_notional = (size * price) if size is not None else None
                existing_point = next(
                    (
                        existing
                        for existing in snapshot.cex_points
                        if int(existing.timestamp) == second_key
                    ),
                    None,
                )
                if existing_point is not None:
                    existing_point.timestamp = event_time
                    existing_point.price = composite
                    existing_point.venue = venue
                    if size is not None:
                        existing_point.size = (existing_point.size or 0.0) + size
                    if point_notional is not None:
                        existing_point.notional = (existing_point.notional or 0.0) + point_notional
                else:
                    snapshot.cex_points.insert(
                        0,
                        CexPoint(
                            timestamp=event_time,
                            price=composite,
                            venue=venue,
                            size=size,
                            notional=point_notional,
                        ),
                    )

            self._recompute_snapshot_view(snapshot)

        self.state.mutate_snapshot(mutator)

    def _apply_market_stream_update(self, event: Dict[str, Any]) -> None:
        def mutator(snapshot: Snapshot) -> None:
            event_type = event.get("event_type")
            if event_type is None and "bids" in event and "asks" in event:
                event_type = "book"
            asset_id = str(event.get("asset_id") or "")

            asset_to_quote = {
                snapshot.market.up.token_id: (snapshot.market.up, "Up"),
                snapshot.market.down.token_id: (snapshot.market.down, "Down"),
            }

            def normalize_price_key(value: Any) -> Optional[str]:
                price = safe_float(value)
                if price is None:
                    return None
                return f"{price:.6f}"

            def recompute_quote_from_book(quote: OutcomeQuote) -> None:
                bid_levels: List[Tuple[float, float]] = []
                ask_levels: List[Tuple[float, float]] = []

                for price_key, size in quote.book_bids.items():
                    price = safe_float(price_key)
                    if price is not None and size > 0:
                        bid_levels.append((price, size))

                for price_key, size in quote.book_asks.items():
                    price = safe_float(price_key)
                    if price is not None and size > 0:
                        ask_levels.append((price, size))

                bid_levels.sort(key=lambda item: item[0], reverse=True)
                ask_levels.sort(key=lambda item: item[0])

                if bid_levels:
                    quote.gamma_bid, quote.best_bid_size = bid_levels[0]
                if ask_levels:
                    quote.gamma_ask, quote.best_ask_size = ask_levels[0]
                if not bid_levels:
                    quote.gamma_bid = None
                    quote.best_bid_size = None
                if not ask_levels:
                    quote.gamma_ask = None
                    quote.best_ask_size = None
                if quote.gamma_bid is not None and quote.gamma_ask is not None:
                    quote.midpoint = (quote.gamma_bid + quote.gamma_ask) / 2.0

            def replace_book_side(levels: Any) -> Dict[str, float]:
                result: Dict[str, float] = {}
                for level in levels or []:
                    if not isinstance(level, dict):
                        continue
                    price_key = normalize_price_key(level.get("price"))
                    size = safe_float(level.get("size"), 0.0) or 0.0
                    if price_key is None or size <= 0:
                        continue
                    result[price_key] = size
                return result

            def apply_best_bid_ask(
                quote: OutcomeQuote,
                bid: Optional[float],
                ask: Optional[float],
            ) -> None:
                if bid is not None:
                    quote.gamma_bid = bid
                    if normalize_price_key(bid) not in quote.book_bids:
                        quote.best_bid_size = None
                if ask is not None:
                    quote.gamma_ask = ask
                    if normalize_price_key(ask) not in quote.book_asks:
                        quote.best_ask_size = None
                if quote.gamma_bid is not None and quote.gamma_ask is not None:
                    quote.midpoint = (quote.gamma_bid + quote.gamma_ask) / 2.0

            if event_type == "book":
                mapped = asset_to_quote.get(asset_id)
                if mapped is None:
                    return
                quote, _ = mapped
                quote.book_bids = replace_book_side(event.get("bids"))
                quote.book_asks = replace_book_side(event.get("asks"))
                recompute_quote_from_book(quote)
            elif event_type == "best_bid_ask":
                mapped = asset_to_quote.get(asset_id)
                if mapped is None:
                    return
                quote, _ = mapped
                bid = safe_float(event.get("best_bid"))
                ask = safe_float(event.get("best_ask"))
                apply_best_bid_ask(quote, bid, ask)
            elif event_type == "price_change":
                for change in event.get("price_changes") or []:
                    if not isinstance(change, dict):
                        continue
                    mapped = asset_to_quote.get(str(change.get("asset_id") or ""))
                    if mapped is None:
                        continue
                    quote, _ = mapped
                    trade_price = safe_float(change.get("price"))
                    if trade_price is not None:
                        quote.last_trade = trade_price
                    level_size = safe_float(change.get("size"), 0.0) or 0.0
                    price_key = normalize_price_key(change.get("price"))
                    side = (change.get("side") or "").upper()
                    if price_key is not None:
                        if side == "BUY":
                            if level_size <= 0:
                                quote.book_bids.pop(price_key, None)
                            else:
                                quote.book_bids[price_key] = level_size
                        elif side == "SELL":
                            if level_size <= 0:
                                quote.book_asks.pop(price_key, None)
                            else:
                                quote.book_asks[price_key] = level_size
                    bid = safe_float(change.get("best_bid"))
                    ask = safe_float(change.get("best_ask"))
                    recompute_quote_from_book(quote)
                    apply_best_bid_ask(quote, bid, ask)
            elif event_type == "last_trade_price":
                mapped = asset_to_quote.get(asset_id)
                if mapped is None:
                    return
                quote, outcome = mapped
                trade_price = safe_float(event.get("price"))
                if trade_price is not None:
                    quote.last_trade = trade_price
                trade_timestamp = max(1, safe_int(event.get("timestamp"), 0) // 1000)
                trade_record = {
                    "asset": asset_id,
                    "outcome": outcome,
                    "side": event.get("side") or "",
                    "price": trade_price,
                    "size": safe_float(event.get("size"), 0.0) or 0.0,
                    "timestamp": trade_timestamp,
                }
                seen = set()
                merged: List[Dict[str, Any]] = []
                for trade in [trade_record] + snapshot.trades:
                    key = (
                        trade.get("asset"),
                        trade.get("timestamp"),
                        trade.get("price"),
                        trade.get("size"),
                        trade.get("side"),
                    )
                    if key in seen:
                        continue
                    seen.add(key)
                    merged.append(trade)
                snapshot.trades = merged[: Config.MAX_STREAM_TRADES]
            else:
                return

            snapshot.market_stream_at = time.time()
            self._recompute_snapshot_view(snapshot)

        self.state.mutate_snapshot(mutator)

    def _binance_stream_loop(self) -> None:
        if not self.streams_enabled:
            return

        while not self.stop_event.is_set():
            ws = None
            try:
                ws = create_connection(Config.BINANCE_WS_URL, timeout=1)
                while not self.stop_event.is_set():
                    try:
                        raw = ws.recv()
                    except WebSocketTimeoutException:
                        continue

                    if not raw:
                        continue

                    try:
                        message = json.loads(raw)
                    except json.JSONDecodeError:
                        continue

                    if not isinstance(message, dict):
                        continue
                    if message.get("e") not in {"trade", "aggTrade"}:
                        continue

                    price = safe_float(message.get("p"))
                    size = safe_float(message.get("q"))
                    timestamp_ms = safe_int(message.get("T") or message.get("E"), 0)
                    if price is None or timestamp_ms <= 0:
                        continue
                    self._apply_cex_stream_update(
                        "binance",
                        price,
                        size,
                        timestamp_ms / 1000.0,
                    )
            except Exception:
                pass
            finally:
                try:
                    if ws is not None:
                        ws.close()
                except Exception:
                    pass

            if not self.stop_event.is_set():
                time.sleep(Config.STREAM_RECONNECT_SECONDS)

    def _coinbase_stream_loop(self) -> None:
        if not self.streams_enabled:
            return

        subscribe = {
            "type": "subscribe",
            "product_ids": ["BTC-USD"],
            "channels": ["ticker"],
        }

        while not self.stop_event.is_set():
            ws = None
            try:
                ws = create_connection(Config.COINBASE_WS_URL, timeout=1)
                ws.send(json.dumps(subscribe))

                while not self.stop_event.is_set():
                    try:
                        raw = ws.recv()
                    except WebSocketTimeoutException:
                        continue

                    if not raw:
                        continue

                    try:
                        message = json.loads(raw)
                    except json.JSONDecodeError:
                        continue

                    if not isinstance(message, dict):
                        continue
                    if message.get("type") != "ticker":
                        continue
                    if message.get("product_id") != "BTC-USD":
                        continue

                    price = safe_float(message.get("price"))
                    size = safe_float(message.get("last_size"))
                    bid = safe_float(message.get("best_bid"))
                    ask = safe_float(message.get("best_ask"))
                    venue_timestamp = parse_iso_timestamp(message.get("time"))
                    if price is None:
                        continue
                    self._apply_cex_stream_update(
                        "coinbase",
                        price,
                        size,
                        venue_timestamp,
                        bid=bid,
                        ask=ask,
                    )
            except Exception:
                pass
            finally:
                try:
                    if ws is not None:
                        ws.close()
                except Exception:
                    pass

            if not self.stop_event.is_set():
                time.sleep(Config.STREAM_RECONNECT_SECONDS)

    def _rtds_loop(self) -> None:
        if not self.streams_enabled:
            return

        subscription = {
            "action": "subscribe",
            "subscriptions": [
                {
                    "topic": "crypto_prices_chainlink",
                    "type": "*",
                    "filters": Config.BTC_RTDS_FILTER,
                }
            ],
        }

        while not self.stop_event.is_set():
            ws = None
            try:
                ws = create_connection(Config.RTDS_WS_URL, timeout=1)
                ws.send(json.dumps(subscription))
                last_ping = 0.0

                while not self.stop_event.is_set():
                    now = time.time()
                    if now - last_ping >= Config.RTDS_PING_SECONDS:
                        ws.send("PING")
                        last_ping = now

                    try:
                        raw = ws.recv()
                    except WebSocketTimeoutException:
                        continue

                    if not raw:
                        continue
                    if raw == "PONG":
                        continue
                    if raw == "PING":
                        ws.send("PONG")
                        continue

                    try:
                        decoded = json.loads(raw)
                    except json.JSONDecodeError:
                        continue

                    messages = decoded if isinstance(decoded, list) else [decoded]
                    for message in messages:
                        if not isinstance(message, dict):
                            continue
                        if message.get("topic") != "crypto_prices_chainlink":
                            continue
                        payload = message.get("payload") or {}
                        if (payload.get("symbol") or "").lower() != "btc/usd":
                            continue
                        price = safe_float(payload.get("value"))
                        timestamp_ms = safe_int(payload.get("timestamp") or message.get("timestamp"), 0)
                        if price is None or timestamp_ms <= 0:
                            continue
                        self._apply_btc_stream_update(price, timestamp_ms)
            except Exception:
                pass
            finally:
                try:
                    if ws is not None:
                        ws.close()
                except Exception:
                    pass

            if not self.stop_event.is_set():
                time.sleep(Config.STREAM_RECONNECT_SECONDS)

    def _market_stream_loop(self) -> None:
        if not self.streams_enabled:
            return

        subscribed_assets: Optional[Tuple[str, str]] = None

        while not self.stop_event.is_set():
            snapshot, _, _, _, _ = self.state.read()
            if snapshot is None:
                time.sleep(0.2)
                continue

            desired_assets = (
                snapshot.market.up.token_id,
                snapshot.market.down.token_id,
            )

            if subscribed_assets == desired_assets:
                time.sleep(0.2)
                continue

            ws = None
            try:
                ws = create_connection(Config.MARKET_WS_URL, timeout=1)
                ws.send(
                    json.dumps(
                        {
                            "assets_ids": list(desired_assets),
                            "type": "market",
                            "custom_feature_enabled": True,
                        }
                    )
                )
                subscribed_assets = desired_assets

                while not self.stop_event.is_set():
                    current_snapshot, _, _, _, _ = self.state.read()
                    current_assets = None
                    if current_snapshot is not None:
                        current_assets = (
                            current_snapshot.market.up.token_id,
                            current_snapshot.market.down.token_id,
                        )
                    if current_assets != subscribed_assets:
                        break

                    try:
                        raw = ws.recv()
                    except WebSocketTimeoutException:
                        continue

                    if not raw:
                        continue

                    try:
                        decoded = json.loads(raw)
                    except json.JSONDecodeError:
                        continue

                    messages = decoded if isinstance(decoded, list) else [decoded]
                    for message in messages:
                        if isinstance(message, dict):
                            self._apply_market_stream_update(message)
            except Exception:
                subscribed_assets = None
            finally:
                try:
                    if ws is not None:
                        ws.close()
                except Exception:
                    pass

            if not self.stop_event.is_set():
                time.sleep(Config.STREAM_RECONNECT_SECONDS)

    def _refresh_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                previous_snapshot, _, _, _, _ = self.state.read()
                snapshot = self.engine.snapshot()
                snapshot = self._merge_live_snapshot(previous_snapshot, snapshot)
                self._recompute_snapshot_view(snapshot)
                self.state.update_snapshot(snapshot)
                self.state.set_status(
                    f"Streaming | market {snapshot.market.slug} | snapshot {datetime.now().strftime('%H:%M:%S')}"
                )
            except Exception as exc:
                self.state.set_status(f"Refresh failed: {exc}", is_error=True)

            if self.once:
                return

            woke_early = self.force_refresh.wait(Config.CURRENT_MARKET_POLL_SECONDS)
            if woke_early:
                self.force_refresh.clear()

    def _handle_command(self, raw: str) -> bool:
        action, params = CommandParser.parse(raw)
        if action == "quit":
            self.stop_event.set()
            self.state.set_status("Shutting down...")
            return True
        if action == "refresh":
            self.force_refresh.set()
            self.state.set_status("Refresh requested...")
            return False
        if action == "help":
            self.state.set_status("Commands: u10 d1.5 su3 sdall r q")
            return False

        snapshot, _, _, _, _ = self.state.read()
        if snapshot is None:
            raise AppError("No market snapshot yet")

        if action == "buy":
            message = self.trader.buy_dollars(snapshot.market, params["outcome"], params["amount_usd"])
            self.state.set_status(message)
            self.force_refresh.set()
            return False

        if action == "sell":
            message = self.trader.sell_shares(snapshot.market, params["outcome"], params["shares"])
            self.state.set_status(message)
            self.force_refresh.set()
            return False

        if action == "sell_all":
            outcome = params["outcome"]
            live_position = next((pos for pos in snapshot.positions if pos.outcome.lower() == outcome.lower()), None)
            if live_position is None or live_position.size <= 0:
                raise AppError(f"No live {outcome} position to sell")
            message = self.trader.sell_shares(snapshot.market, outcome, live_position.size)
            self.state.set_status(message)
            self.force_refresh.set()
            return False

        raise AppError(f"Unsupported action: {action}")

    def _command_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                raw = self.command_queue.get(timeout=0.25)
            except queue.Empty:
                continue

            try:
                should_quit = self._handle_command(raw)
                if should_quit:
                    return
            except Exception as exc:
                self.state.set_status(str(exc), is_error=True)

    def _build_lines(self, snapshot: Snapshot) -> List[Tuple[str, str | StyledTextLine]]:
        remaining = max(0, snapshot.market.end_ts - now_ts())
        positions = snapshot.positions
        total_value = sum(pos.current_value or 0.0 for pos in positions)
        total_pnl = sum(pos.cash_pnl or 0.0 for pos in positions)

        current_price = snapshot.current_price
        price_to_beat = snapshot.price_to_beat
        delta = current_price - price_to_beat if current_price is not None and price_to_beat is not None else None
        delta_pct = ((delta / price_to_beat) * 100.0) if delta is not None and price_to_beat else None

        lines: List[Tuple[str, str | StyledTextLine]] = []
        lines.append(("header", f"{Config.MARKET_LABEL} Polymarket Trader"))
        lines.append(("dim", f"Market: {snapshot.market.slug} | ends in {format_age(remaining)} | user {self.auth.user_address or 'watch-only'}"))
        feed_parts = [f"snapshot {format_age(time.time() - snapshot.captured_at)}"]
        if snapshot.btc_stream_at is not None:
            feed_parts.append(f"btc ws {format_age(time.time() - snapshot.btc_stream_at)}")
        if snapshot.market_stream_at is not None:
            feed_parts.append(f"market ws {format_age(time.time() - snapshot.market_stream_at)}")
        if snapshot.binance_stream_at is not None:
            feed_parts.append(f"binance ws {format_age(time.time() - snapshot.binance_stream_at)}")
        if snapshot.coinbase_stream_at is not None:
            feed_parts.append(f"coinbase ws {format_age(time.time() - snapshot.coinbase_stream_at)}")
        lines.append(("dim", "Feeds         : " + " | ".join(feed_parts)))
        lines.append(("blank", ""))
        lines.append(("label", f"Current price : {format_num(current_price, 2)}"))
        lines.append(("label", f"Price to beat : {format_num(price_to_beat, 2)}"))
        if delta is not None:
            direction = "+" if delta >= 0 else ""
            lines.append(("up" if delta >= 0 else "down", f"Delta         : {direction}{delta:,.2f} ({direction}{delta_pct:.3f}%)"))
        else:
            lines.append(("label", "Delta         : n/a"))

        if snapshot.bullish_pct is not None and snapshot.bearish_pct is not None:
            lines.append(("label", f"Momentum      : {snapshot.bullish_pct:.1f}% bullish | {snapshot.bearish_pct:.1f}% bearish"))
        else:
            lines.append(("label", "Momentum      : n/a"))
        if snapshot.momentum_reasons:
            lines.append(("dim", "Why           : " + " | ".join(snapshot.momentum_reasons)))
        if snapshot.market_prob_up is not None:
            lines.append(("dim", f"Market lean   : Up {snapshot.market_prob_up * 100:.1f}% | Down {(1 - snapshot.market_prob_up) * 100:.1f}%"))
        lines.append(("segments", self._minute_tape_segments(snapshot)))

        lines.append(("blank", ""))
        lines.append(
            (
                "dim",
                "Quotes        : "
                f"Up {format_cents(snapshot.market.up.gamma_bid)}/{format_cents(snapshot.market.up.gamma_ask)} live {format_cents(snapshot.market.up.display_price)}"
                f" | Down {format_cents(snapshot.market.down.gamma_bid)}/{format_cents(snapshot.market.down.gamma_ask)} live {format_cents(snapshot.market.down.display_price)}",
            )
        )
        lines.append(("blank", ""))
        lines.append(("header", "Alpha"))
        if not snapshot.alpha_ideas:
            lines.append(("dim", "No alpha ideas yet"))
        else:
            for idea in snapshot.alpha_ideas:
                style = "dim"
                if idea.stance == "BUY UP":
                    style = "up"
                elif idea.stance == "BUY DOWN":
                    style = "down"
                elif idea.stance in {"SKIP", "WAIT"}:
                    style = "dim"
                lines.append(
                    (
                        style,
                        (
                            f"{idea.name}: {idea.stance}"
                            f" | conf {format_pct(idea.confidence_pct, 0)}"
                            f" | fair {format_cents(idea.fair_price)}"
                            f" | mkt {format_cents(idea.market_price)}"
                            f" | edge {format_signed_cents(idea.net_edge)}"
                        ),
                    )
                )
                detail_parts: List[str] = []
                if idea.status:
                    detail_parts.append(idea.status)
                if idea.reasons:
                    detail_parts.extend(idea.reasons[:2])
                if detail_parts:
                    lines.append(("dim", "  " + " | ".join(detail_parts)))

        lines.append(("blank", ""))
        lines.append(("header", "My current positions"))
        if not positions:
            lines.append(("dim", "No live position in the current market"))
        else:
            for pos in positions:
                pnl = pos.cash_pnl or 0.0
                lines.append(
                    (
                        "up" if pnl >= 0 else "down",
                        (
                            f"{pos.outcome:<5} {pos.size:>8.2f} sh | avg {pos.avg_price:>5.3f} | "
                            f"mark {format_num(pos.mark_price, 3):>6} | value {format_usd(pos.current_value):>10} | "
                            f"PNL {format_signed_usd(pnl)} "
                            f"({format_pct(pos.percent_pnl, 1)})"
                        ),
                    )
                )
            lines.append(
                (
                    "up" if total_pnl >= 0 else "down",
                    f"Total value {format_usd(total_value)} | total PNL {format_signed_usd(total_pnl)}",
                )
            )

        lines.append(("blank", ""))
        lines.append(("dim", "Commands: u10 d1.5 su3 sdall r q"))
        return lines

    def _line_to_text(self, line: str | StyledTextLine) -> str:
        if isinstance(line, list):
            return "".join(text for _, text in line)
        return line

    def _style_attr(self, style: str) -> int:
        attr = curses.A_NORMAL
        if style == "header":
            attr = curses.color_pair(1) | curses.A_BOLD
        elif style == "up":
            attr = curses.color_pair(2)
        elif style == "down":
            attr = curses.color_pair(3)
        elif style == "dim":
            attr = curses.A_DIM
        elif style == "label":
            attr = curses.A_BOLD
        elif style == "dot_up_weak":
            attr = curses.color_pair(2) | curses.A_DIM
        elif style == "dot_up_medium":
            attr = curses.color_pair(2)
        elif style == "dot_up_strong":
            attr = curses.color_pair(2) | curses.A_BOLD
        elif style == "dot_down_weak":
            attr = curses.color_pair(3) | curses.A_DIM
        elif style == "dot_down_medium":
            attr = curses.color_pair(3)
        elif style == "dot_down_strong":
            attr = curses.color_pair(3) | curses.A_BOLD
        return attr

    def run_once(self) -> int:
        self._refresh_loop()
        snapshot, error, status, status_is_error, _ = self.state.read()
        if snapshot is None:
            print(error or status)
            return 1

        for _, line in self._build_lines(snapshot):
            rendered = self._line_to_text(line)
            if rendered:
                print(rendered)
        print("")
        print(f"Status: {status}")
        return 0

    def run(self) -> int:
        if self.once:
            return self.run_once()

        refresh_thread = threading.Thread(target=self._refresh_loop, name="refresh", daemon=True)
        command_thread = threading.Thread(target=self._command_loop, name="commands", daemon=True)
        rtds_thread = threading.Thread(target=self._rtds_loop, name="rtds", daemon=True)
        market_stream_thread = threading.Thread(target=self._market_stream_loop, name="market-stream", daemon=True)
        binance_thread = threading.Thread(target=self._binance_stream_loop, name="binance", daemon=True)
        coinbase_thread = threading.Thread(target=self._coinbase_stream_loop, name="coinbase", daemon=True)
        refresh_thread.start()
        command_thread.start()
        rtds_thread.start()
        market_stream_thread.start()
        binance_thread.start()
        coinbase_thread.start()

        try:
            curses.wrapper(self._curses_main)
        finally:
            self.stop_event.set()
            self.force_refresh.set()
            refresh_thread.join(timeout=1.5)
            command_thread.join(timeout=1.5)
            rtds_thread.join(timeout=1.5)
            market_stream_thread.join(timeout=1.5)
            binance_thread.join(timeout=1.5)
            coinbase_thread.join(timeout=1.5)
        return 0

    def _curses_main(self, stdscr: "curses._CursesWindow") -> None:
        curses.curs_set(1)
        stdscr.nodelay(True)
        stdscr.keypad(True)
        try:
            curses.start_color()
            curses.use_default_colors()
            curses.init_pair(1, curses.COLOR_CYAN, -1)
            curses.init_pair(2, curses.COLOR_GREEN, -1)
            curses.init_pair(3, curses.COLOR_RED, -1)
            curses.init_pair(4, curses.COLOR_YELLOW, -1)
        except curses.error:
            pass

        input_buffer = ""

        while not self.stop_event.is_set():
            snapshot, error, status, status_is_error, status_at = self.state.read()
            stdscr.erase()
            height, width = stdscr.getmaxyx()

            if snapshot is None:
                lines = [("header", "Loading live BTC 5m market...")]
                if error:
                    lines.append(("down", error))
            else:
                lines = self._build_lines(snapshot)

            row = 0
            for style, line in lines:
                if row >= height - 3:
                    break
                if isinstance(line, list):
                    col = 0
                    for segment_style, segment_text in line:
                        if col >= width - 1:
                            break
                        try:
                            stdscr.addnstr(
                                row,
                                col,
                                segment_text,
                                max(0, width - col - 1),
                                self._style_attr(segment_style),
                            )
                        except curses.error:
                            pass
                        col += len(segment_text)
                else:
                    try:
                        stdscr.addnstr(
                            row,
                            0,
                            line,
                            max(0, width - 1),
                            self._style_attr(style),
                        )
                    except curses.error:
                        pass
                row += 1

            status_prefix = "Error" if status_is_error else "Status"
            status_line = f"{status_prefix}: {status} | {format_age(time.time() - status_at)} ago"
            try:
                stdscr.addnstr(height - 2, 0, status_line, max(0, width - 1), curses.color_pair(4))
            except curses.error:
                pass
            prompt = f"> {input_buffer}"
            try:
                stdscr.addnstr(height - 1, 0, prompt, max(0, width - 1), curses.A_BOLD)
            except curses.error:
                pass
            try:
                stdscr.move(height - 1, min(len(prompt), max(0, width - 1)))
            except curses.error:
                pass
            stdscr.refresh()

            try:
                key = stdscr.get_wch()
            except curses.error:
                time.sleep(0.05)
                continue

            if key in ("\n", "\r"):
                raw = input_buffer.strip()
                input_buffer = ""
                if raw:
                    self.command_queue.put(raw)
                continue

            if key in ("\x1b",):
                input_buffer = ""
                continue

            if key in (curses.KEY_BACKSPACE, "\b", "\x7f"):
                input_buffer = input_buffer[:-1]
                continue

            if key == curses.KEY_RESIZE:
                continue

            if isinstance(key, str) and key.isprintable():
                input_buffer += key


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Fast BTC 5m Polymarket CLI trader")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Print one live snapshot and exit",
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()
    app = App(once=args.once)
    return app.run()


if __name__ == "__main__":
    raise SystemExit(main())
