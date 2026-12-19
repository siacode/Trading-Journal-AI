"""REST-only SQLite cache for Exit Lab 1-minute bars. Feed is part of every key; incomplete data stays incomplete."""
from dataclasses import asdict
from datetime import datetime, timedelta
import threading
import time
import httpx
import market_data
from .models import Bar, UTC, iso, timestamp, digest, continuous

_lock = threading.Lock()
_last_request = 0.0

_MISSING_CREDENTIALS_MSG = (
    "Market data credentials missing; set POLYGON_API_KEY (or POLYGON_ENV_FILE) "
    "or ALPACA_ENV_FILE / APCA_API_KEY_ID / APCA_API_SECRET_KEY"
)


def throttle(min_interval: float = market_data.DEFAULT_MIN_INTERVAL_S):
    global _last_request
    with _lock:
        delay = max(0.0, min_interval - (time.monotonic() - _last_request))
        time.sleep(delay)
        _last_request = time.monotonic()


_DEFAULT_THROTTLE = throttle


def credentials():
    provider = market_data.resolve_provider()
    if not provider:
        raise ValueError(_MISSING_CREDENTIALS_MSG)
    return provider.headers


_DEFAULT_CREDENTIALS = credentials


def _active_provider():
    """Resolve the active MarketDataProvider while honoring monkeypatched `bars.credentials` in tests."""
    if credentials is _DEFAULT_CREDENTIALS:
        provider = market_data.resolve_provider()
        if not provider:
            raise ValueError(_MISSING_CREDENTIALS_MSG)
        return provider
    return market_data.AlpacaProvider(headers=credentials())


def put_bars(conn, symbol, bars):
    now = iso(datetime.now(UTC))
    for b in bars:
        raw = asdict(b)
        conn.execute("""INSERT INTO market_bars
            (symbol,ts,feed,open,high,low,close,volume,vwap,fetched_at,revision_hash)
            VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol,ts,feed) DO UPDATE SET
            open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,
            volume=excluded.volume,vwap=excluded.vwap,fetched_at=excluded.fetched_at,
            revision_hash=excluded.revision_hash""",
            (symbol.upper(), iso(b.ts), b.feed, b.open, b.high, b.low, b.close,
             b.volume, b.vwap, now, digest(raw)))


def cached(conn, symbol, start, end, feed):
    rows = conn.execute("SELECT * FROM market_bars WHERE symbol=? AND ts>=? AND ts<? AND feed=? ORDER BY ts",
                        (symbol.upper(), iso(start), iso(end), feed))
    return [Bar(timestamp(r["ts"]), r["open"], r["high"], r["low"], r["close"], r["volume"], r["feed"], r["vwap"]) for r in rows]


def covered(conn, symbol, start, end, feed, existing=None):
    """True when a window needs no request: fetched before (sparse windows stay sparse) or gap-free."""
    if existing is None:
        existing = cached(conn, symbol, start, end, feed)
    fetched = conn.execute("SELECT 1 FROM market_bar_windows WHERE symbol=? AND feed=? AND start<=? AND end>=?",
                           (symbol.upper(), feed, iso(start), iso(end))).fetchone()
    return bool(fetched) or continuous(existing, start, end)


def loadable(end, now=None):
    return end <= (now or datetime.now(UTC)) - timedelta(minutes=15)


def fetch(conn, symbol, start, end, feed="sip", refresh=False, client=None):
    if feed not in ("sip", "iex") or end <= start:
        raise ValueError("invalid_bar_request")
    if not loadable(end):
        # Providers with 15-min delayed feeds clip today's live window instead of refusing it.
        # The clipped window is recorded as fetched only up to its clipped end, so a later
        # request for the full window fetches the rest.
        end = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=15)
        if end <= start:
            raise ValueError("Prices for this session are not available yet. Try again 15 minutes after the bars you need.")
    existing = cached(conn, symbol, start, end, feed)
    if not refresh and covered(conn, symbol, start, end, feed, existing):
        return {"feed": feed, "bars": len(existing), "cached": True}
    provider = _active_provider()
    pace_fn = (lambda: throttle(provider.min_interval_s())) if throttle is _DEFAULT_THROTTLE else throttle
    own_client = client is None
    client = client or httpx.Client(timeout=30)
    try:
        selected, collected = provider.fetch_minute_bars(client, symbol, start, end, feed, pace_fn)
        # Complete response replaces the requested slice, including removed revisions.
        with conn:
            conn.execute("DELETE FROM market_bars WHERE symbol=? AND feed=? AND ts>=? AND ts<?",
                         (symbol.upper(), selected, iso(start), iso(end)))
            put_bars(conn, symbol, collected)
            conn.execute("INSERT OR IGNORE INTO market_bar_windows VALUES(?,?,?,?)",
                         (symbol.upper(), selected, iso(start), iso(end)))
        return {"feed": selected, "bars": len(collected), "cached": False, "fallback": selected != feed}
    finally:
        if own_client:
            client.close()
