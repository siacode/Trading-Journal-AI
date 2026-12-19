"""Extensible market-data provider layer shared by Trade charts (/api/chart) and Exit Lab.

Each provider is a small self-contained class implementing `MarketDataProvider` and registered
in `PROVIDERS`. Adding a new data source (e.g. Schwab price_history or Databento) requires only
adding one class and registering it in `PROVIDERS` — zero changes to `main.py` or `exitlab/bars.py`.
"""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from datetime import date, datetime, timedelta
import math
import os
import time
from typing import Protocol, Self
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import httpx
from dotenv import dotenv_values

from exitlab.models import Bar, UTC, iso, timestamp

DEFAULT_POLYGON_BASE = "https://api.polygon.io"
DEFAULT_MIN_INTERVAL_S = 1.01
MAX_CHART_CACHE_ENTRIES = 256
_ET = ZoneInfo("America/New_York")

ALLOWED_CHART_TIMEFRAMES = {
    "1Min", "3Min", "5Min", "10Min", "15Min", "30Min", "1Hour", "1Day", "1Week",
}
_WIDE_RANGE_TIMEFRAMES = {"1Day", "1Week"}
_WIDE_DAYS_BACK_CAP = {"1Day": 3650, "1Week": 5475}
_POLYGON_TIMEFRAMES = {
    "1Min": (1, "minute"),
    "3Min": (3, "minute"),
    "5Min": (5, "minute"),
    "10Min": (10, "minute"),
    "15Min": (15, "minute"),
    "30Min": (30, "minute"),
    "1Hour": (1, "hour"),
    "1Day": (1, "day"),
    "1Week": (1, "week"),
}

# In-memory LRU cache of completed past-day chart responses (zero DB schema changes;
# avoids repeat API calls when switching timeframes or revisiting trades on free-tier keys).
_CHART_CACHE: OrderedDict[tuple, list[dict]] = OrderedDict()


def clear_chart_cache() -> None:
    _CHART_CACHE.clear()


def same_origin(base: str, candidate: str) -> bool:
    a, b = urlparse(base), urlparse(candidate)
    return (a.scheme, a.netloc) == (b.scheme, b.netloc)


def _retry_delay(response, attempt: int, *, base_delay: float = 1.0, max_wait: float = 30.0) -> float:
    try:
        header_wait = float(response.headers.get("Retry-After") or 0)
        if not math.isfinite(header_wait) or header_wait < 0:
            header_wait = 0.0
    except ValueError:
        header_wait = 0.0
    return min(max_wait, max(base_delay * (2 ** attempt), header_wait))


def _get_sync_with_retry(client, url, params, headers, throttle_fn):
    response = None
    for attempt in range(4):
        throttle_fn()
        response = client.get(url, params=params, headers=headers)
        if response.status_code != 429 and response.status_code < 500:
            break
        if attempt < 3:
            time.sleep(_retry_delay(response, attempt, base_delay=1.0, max_wait=30.0))
    return response


def _is_completed_window(trade_day: date, tf: str) -> bool:
    today_et = datetime.now(_ET).date()
    if tf in _WIDE_RANGE_TIMEFRAMES:
        return (trade_day + timedelta(days=10)) < today_et
    return trade_day < today_et


# ── Provider Protocol ──────────────────────────────────────────────────────────

class MarketDataProvider(Protocol):
    name: str
    headers: dict[str, str]

    @classmethod
    def from_env(cls, **opts) -> Self | None: ...
    @property
    def cache_scope(self) -> str: ...
    def min_interval_s(self) -> float: ...
    def format_http_error(self, status_code: int) -> str: ...
    def fetch_minute_bars(
        self, client, symbol: str, start: datetime, end: datetime, feed: str, throttle_fn,
    ) -> tuple[str, list[Bar]]: ...
    async def fetch_chart_bars(
        self, client, ticker: str, start_day: date, trade_day: date, tf: str, *,
        wide: bool, fetch_fn=None,
    ) -> list[dict]: ...


# ── Alpaca Provider ────────────────────────────────────────────────────────────

class AlpacaProvider:
    name = "alpaca"

    def __init__(self, headers: dict[str, str], feed: str = "iex"):
        self.headers = headers
        self.feed = feed or "iex"

    @property
    def cache_scope(self) -> str:
        return self.feed

    @classmethod
    def from_env(
        cls,
        *,
        alpaca_key: str | None = None,
        alpaca_secret: str | None = None,
        feed: str | None = None,
    ) -> AlpacaProvider | None:
        path = os.getenv("ALPACA_ENV_FILE")
        if path:
            values = dotenv_values(path)
            key = (values.get("ALPACA_TRADING_KEY") or values.get("APCA_API_KEY_ID") or "").strip()
            secret = (values.get("ALPACA_TRADING_SECRET") or values.get("APCA_API_SECRET_KEY") or "").strip()
        else:
            key = ((os.getenv("APCA_API_KEY_ID") or "") if alpaca_key is None else (alpaca_key or "")).strip()
            secret = ((os.getenv("APCA_API_SECRET_KEY") or "") if alpaca_secret is None else (alpaca_secret or "")).strip()
        if not key or key.startswith("your_") or not secret:
            return None
        resolved_feed = (feed if feed is not None else os.getenv("ALPACA_DATA_FEED", "iex")).strip() or "iex"
        return cls({"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret}, feed=resolved_feed)

    def min_interval_s(self) -> float:
        return DEFAULT_MIN_INTERVAL_S

    def format_http_error(self, status_code: int) -> str:
        detail = "subscription required for this feed" if status_code == 403 else str(status_code)
        return f"Alpaca API error: {detail}"

    def fetch_minute_bars(
        self, client, symbol: str, start: datetime, end: datetime, feed: str, throttle_fn,
    ) -> tuple[str, list[Bar]]:
        selected = feed
        while True:
            collected, token, seen = [], None, set()
            while True:
                params = {
                    "symbols": symbol.upper(), "start": iso(start), "end": iso(end),
                    "timeframe": "1Min", "feed": selected, "adjustment": "raw", "limit": 10000,
                    "sort": "asc",
                }
                if token:
                    params["page_token"] = token
                response = _get_sync_with_retry(
                    client, "https://data.alpaca.markets/v2/stocks/bars", params, self.headers, throttle_fn,
                )
                if response.status_code == 403 and selected == "sip":
                    break
                if response.status_code != 200:
                    raise ValueError(f"Alpaca historical bars failed (HTTP {response.status_code})")
                data = response.json()
                for b in data.get("bars", {}).get(symbol.upper(), []):
                    ts = timestamp(b["t"])
                    if start <= ts < end:
                        collected.append(Bar(ts, b["o"], b["h"], b["l"], b["c"], b["v"], selected, b.get("vw")))
                token = data.get("next_page_token")
                if not token:
                    return selected, collected
                if token in seen:
                    raise ValueError("Alpaca pagination repeated a token; cache unchanged")
                seen.add(token)
            selected = "iex"

    @staticmethod
    async def fetch_chart_raw(client, url, base_params, headers, max_bars=5000) -> list[dict]:
        """Follow Alpaca's next_page_token until exhausted or max_bars is hit."""
        bars = []
        page_token = None
        while True:
            params = dict(base_params)
            if page_token:
                params["page_token"] = page_token
            resp = await client.get(url, params=params, headers=headers)
            resp.raise_for_status()
            data = resp.json()
            bars.extend(data.get("bars", []))
            page_token = data.get("next_page_token")
            if not page_token or len(bars) >= max_bars:
                break
        return bars

    async def fetch_chart_bars(
        self, client, ticker: str, start_day: date, trade_day: date, tf: str, *,
        wide: bool, fetch_fn=None,
    ) -> list[dict]:
        url = f"https://data.alpaca.markets/v2/stocks/{ticker}/bars"
        if wide:
            end_day = min(trade_day + timedelta(days=10), datetime.now(UTC).date())
            params = {
                "timeframe": tf,
                "start": start_day.isoformat(),
                "end": end_day.isoformat(),
                "limit": 1000,
                "feed": self.feed,
                "adjustment": "raw",
            }
        else:
            params = {
                "timeframe": tf,
                # US Eastern with the real offset of each day (EDT -04:00, EST -05:00).
                "start": datetime(start_day.year, start_day.month, start_day.day, 9, 30, tzinfo=_ET).isoformat(),
                "end": datetime(trade_day.year, trade_day.month, trade_day.day, 16, 0, tzinfo=_ET).isoformat(),
                "limit": 1000,
                "feed": self.feed,
                "adjustment": "raw",
            }
        fetcher = fetch_fn or self.fetch_chart_raw
        try:
            raw_bars = await fetcher(client, url, params, self.headers)
        except httpx.HTTPStatusError as e:
            # A 403 on a non-iex feed means the key's tier doesn't carry that feed's
            # subscription. Retry once on iex, which every Alpaca account can read.
            if e.response.status_code == 403 and params["feed"] != "iex":
                raw_bars = await fetcher(client, url, dict(params, feed="iex"), self.headers)
            else:
                raise
        return [
            {
                "t": bar.get("t", ""),
                "o": bar.get("o", 0),
                "h": bar.get("h", 0),
                "l": bar.get("l", 0),
                "c": bar.get("c", 0),
                "v": bar.get("v", 0),
                "vw": bar.get("vw"),
            }
            for bar in raw_bars
        ]


# ── Polygon.io / Massive Provider ──────────────────────────────────────────────

class PolygonProvider:
    name = "polygon"

    def __init__(self, headers: dict[str, str], base_url: str = DEFAULT_POLYGON_BASE):
        self.headers = headers
        self.base_url = base_url.strip().rstrip("/") or DEFAULT_POLYGON_BASE

    @property
    def cache_scope(self) -> str:
        return self.base_url

    @classmethod
    def from_env(cls, **_ignored) -> PolygonProvider | None:
        path = os.getenv("POLYGON_ENV_FILE")
        if path:
            values = dotenv_values(path)
            raw = values.get("POLYGON_API_KEY") or values.get("MASSIVE_API_KEY") or ""
        else:
            raw = os.getenv("POLYGON_API_KEY") or os.getenv("MASSIVE_API_KEY") or ""
        key = raw.strip()
        if not key or key.startswith("your_"):
            return None
        base = (os.getenv("POLYGON_API_BASE") or DEFAULT_POLYGON_BASE).strip().rstrip("/")
        return cls({"Authorization": f"Bearer {key}"}, base_url=base)

    def min_interval_s(self) -> float:
        raw = (os.getenv("POLYGON_RPM") or "").strip()
        if raw:
            try:
                rpm = float(raw)
                if math.isfinite(rpm) and rpm > 0:
                    return max(DEFAULT_MIN_INTERVAL_S, 60.0 / rpm + 0.1)
            except ValueError:
                pass
        return DEFAULT_MIN_INTERVAL_S

    def format_http_error(self, status_code: int) -> str:
        return f"Polygon API error: {status_code}"

    def fetch_minute_bars(
        self, client, symbol: str, start: datetime, end: datetime, feed: str, throttle_fn,
    ) -> tuple[str, list[Bar]]:
        if feed != "sip":
            raise ValueError("Polygon provides consolidated SIP bars only; request feed='sip'")
        start_ms = int(start.astimezone(UTC).timestamp() * 1000)
        end_ms = int((end - timedelta(milliseconds=1)).astimezone(UTC).timestamp() * 1000)
        url = f"{self.base_url}/v2/aggs/ticker/{symbol.upper()}/range/1/minute/{start_ms}/{end_ms}"
        params: dict | None = {"adjusted": "false", "sort": "asc", "limit": 50000}
        collected, seen = [], set()
        while True:
            response = _get_sync_with_retry(client, url, params, self.headers, throttle_fn)
            if response.status_code != 200:
                raise ValueError(f"Polygon historical bars failed (HTTP {response.status_code})")
            data = response.json()
            for b in data.get("results") or []:
                ts = datetime.fromtimestamp(b["t"] / 1000.0, tz=UTC)
                if start <= ts < end:
                    vw_raw = b.get("vw")
                    vw = float(vw_raw) if vw_raw is not None and float(vw_raw) > 0 else None
                    collected.append(Bar(ts, float(b["o"]), float(b["h"]), float(b["l"]), float(b["c"]),
                                         float(b.get("v") or 0), feed, vw))
            next_url = data.get("next_url")
            if not next_url:
                return feed, collected
            if not same_origin(self.base_url, next_url):
                raise ValueError("Polygon pagination returned an unexpected host; cache unchanged")
            if next_url in seen:
                raise ValueError("Polygon pagination repeated a URL; cache unchanged")
            seen.add(next_url)
            url, params = next_url, None

    @staticmethod
    async def fetch_chart_raw(client, url, base_params, headers, max_bars=5000) -> list[dict]:
        """Fetch unadjusted aggregate bars from Polygon.io / Massive with bounded 429/5xx retry."""
        bars = []
        next_url, params, seen = url, dict(base_params), set()
        while True:
            resp = None
            for attempt in range(3):
                resp = await client.get(next_url, params=params, headers=headers)
                if resp.status_code != 429 and resp.status_code < 500:
                    break
                if attempt < 2:
                    await asyncio.sleep(_retry_delay(resp, attempt, base_delay=0.5, max_wait=5.0))
            resp.raise_for_status()
            data = resp.json()
            # Keep the latest max_bars tail so a wide multi-page request never drops the trade day.
            bars = (bars + (data.get("results") or []))[-max_bars:]
            cand = data.get("next_url")
            if not cand:
                break
            if not same_origin(url, cand):
                raise ValueError("Polygon pagination returned an unexpected host")
            if cand in seen:
                raise ValueError("Polygon pagination repeated a URL")
            seen.add(cand)
            next_url, params = cand, None
        return bars

    async def fetch_chart_bars(
        self, client, ticker: str, start_day: date, trade_day: date, tf: str, *,
        wide: bool, fetch_fn=None,
    ) -> list[dict]:
        mult, span = _POLYGON_TIMEFRAMES[tf]
        if wide:
            end_day = min(trade_day + timedelta(days=10), datetime.now(UTC).date())
            from_arg, to_arg = start_day.isoformat(), end_day.isoformat()
        else:
            start_dt = datetime(start_day.year, start_day.month, start_day.day, 9, 30, tzinfo=_ET)
            # Polygon's `to` is inclusive: stop 1 ms before 16:00 ET so after-hours 16:00 doesn't
            # skew the RTH close / TradeDetail "End of day" What-If price.
            end_dt = datetime(trade_day.year, trade_day.month, trade_day.day, 16, 0, tzinfo=_ET) - timedelta(milliseconds=1)
            from_arg = str(int(start_dt.astimezone(UTC).timestamp() * 1000))
            to_arg = str(int(end_dt.astimezone(UTC).timestamp() * 1000))
        url = f"{self.base_url}/v2/aggs/ticker/{ticker}/range/{mult}/{span}/{from_arg}/{to_arg}"
        params = {"adjusted": "false", "sort": "asc", "limit": 50000}
        fetcher = fetch_fn or self.fetch_chart_raw
        raw_bars = await fetcher(client, url, params, self.headers)
        bars = []
        for bar in raw_bars:
            dt_utc = datetime.fromtimestamp(bar["t"] / 1000.0, tz=UTC)
            if wide:
                # Polygon stamps recent daily/weekly bars at 02:00Z (21:00 ET the prior evening);
                # pin to 05:00Z on the bar's UTC date so both UTC and ET calendar dates match.
                t_str = f"{dt_utc.date().isoformat()}T05:00:00Z"
            else:
                t_str = dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
            bars.append({
                "t": t_str,
                "o": bar.get("o", 0),
                "h": bar.get("h", 0),
                "l": bar.get("l", 0),
                "c": bar.get("c", 0),
                "v": bar.get("v", 0),
                "vw": bar.get("vw"),
            })
        return bars


# ── Provider Registry & Shared Chart Entrypoint ────────────────────────────────

# Ordered by default priority when MARKET_DATA_PROVIDER is unset.
PROVIDERS: dict[str, type] = {
    "alpaca": AlpacaProvider,
    "polygon": PolygonProvider,
}


def resolve_provider(
    *,
    alpaca_key: str | None = None,
    alpaca_secret: str | None = None,
    alpaca_feed: str | None = None,
) -> MarketDataProvider | None:
    """Resolve the active market-data provider consistently for Exit Lab and Trade charts.

    Precedence: explicit MARKET_DATA_PROVIDER -> explicit ALPACA_ENV_FILE -> first configured
    provider in PROVIDERS order (Alpaca first, then Polygon, then any future provider).
    """
    opts = {"alpaca_key": alpaca_key, "alpaca_secret": alpaca_secret, "feed": alpaca_feed}
    explicit = (os.getenv("MARKET_DATA_PROVIDER") or "").strip().lower()
    if explicit:
        cls = PROVIDERS.get(explicit)
        if cls is None:
            raise ValueError(
                f"Unsupported MARKET_DATA_PROVIDER {explicit!r}; expected one of: {', '.join(PROVIDERS)}"
            )
        return cls.from_env(**opts)

    if os.getenv("ALPACA_ENV_FILE"):
        return AlpacaProvider.from_env(**opts)

    for cls in PROVIDERS.values():
        provider = cls.from_env(**opts)
        if provider is not None:
            return provider
    return None


async def fetch_chart_bars_async(
    provider: MarketDataProvider,
    ticker: str,
    date_str: str,
    tf: str,
    days_back: int,
    *,
    fetch_fn=None,
) -> list[dict]:
    """Validate chart parameters, serve completed past days from LRU cache, and delegate to `provider`."""
    ticker = ticker.upper()
    tf = tf if tf in ALLOWED_CHART_TIMEFRAMES else "5Min"
    wide = tf in _WIDE_RANGE_TIMEFRAMES
    days_back = (
        min(days_back, _WIDE_DAYS_BACK_CAP.get(tf, days_back))
        if wide
        else min(days_back, 90)
    )
    trade_day = datetime.strptime(date_str, "%Y-%m-%d").date()
    start_day = trade_day - timedelta(days=days_back - 1)

    use_cache = _is_completed_window(trade_day, tf) and fetch_fn is None
    cache_key = (provider.name, ticker, date_str, tf, days_back, provider.cache_scope)
    if use_cache and cache_key in _CHART_CACHE:
        _CHART_CACHE.move_to_end(cache_key)
        return list(_CHART_CACHE[cache_key])

    async with httpx.AsyncClient(timeout=20.0) as client:
        bars = await provider.fetch_chart_bars(
            client, ticker, start_day, trade_day, tf, wide=wide, fetch_fn=fetch_fn,
        )

    if use_cache and bars:
        _CHART_CACHE[cache_key] = list(bars)
        _CHART_CACHE.move_to_end(cache_key)
        if len(_CHART_CACHE) > MAX_CHART_CACHE_ENTRIES:
            _CHART_CACHE.popitem(last=False)
    return bars
