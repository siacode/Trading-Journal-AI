"""Extensible MarketDataProvider layer (market_data.py): AlpacaProvider, PolygonProvider, PROVIDERS."""
import asyncio
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
import pytest

BACKEND = Path(__file__).resolve().parents[1]
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

import market_data  # noqa: E402
from exitlab import bars  # noqa: E402
from exitlab.models import MINUTE, timestamp  # noqa: E402
from exitlab.schema import migrate  # noqa: E402


@pytest.fixture(autouse=True)
def clean_chart_cache():
    market_data.clear_chart_cache()
    yield
    market_data.clear_chart_cache()


@pytest.fixture
def mem_db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE trades (id INTEGER PRIMARY KEY, mfe_pct REAL, mae_pct REAL, exit_efficiency REAL)")
    migrate(conn)
    yield conn
    conn.close()


def _clear_provider_env(monkeypatch):
    for var in (
        "ALPACA_ENV_FILE", "APCA_API_KEY_ID", "APCA_API_SECRET_KEY",
        "POLYGON_ENV_FILE", "POLYGON_API_KEY", "MASSIVE_API_KEY",
        "POLYGON_API_BASE", "MARKET_DATA_PROVIDER", "POLYGON_RPM",
    ):
        monkeypatch.delenv(var, raising=False)


def test_provider_resolution_precedence_and_rpm_pacing(tmp_path, monkeypatch):
    _clear_provider_env(monkeypatch)
    with pytest.raises(ValueError, match="APCA_API_KEY_ID"):
        bars.credentials()

    monkeypatch.setenv("MASSIVE_API_KEY", "massive-key-1")
    p = market_data.resolve_provider()
    assert isinstance(p, market_data.PolygonProvider)
    assert p.headers == {"Authorization": "Bearer massive-key-1"}
    assert p.min_interval_s() == market_data.DEFAULT_MIN_INTERVAL_S

    monkeypatch.setenv("POLYGON_RPM", "5")
    assert p.min_interval_s() == pytest.approx(12.1)
    assert market_data.AlpacaProvider(headers={}).min_interval_s() == market_data.DEFAULT_MIN_INTERVAL_S
    monkeypatch.setenv("POLYGON_RPM", "not-a-number")
    assert p.min_interval_s() == market_data.DEFAULT_MIN_INTERVAL_S

    poly_env = tmp_path / "poly.env"
    poly_env.write_text("POLYGON_API_KEY=from-poly-file\n", encoding="utf-8")
    monkeypatch.setenv("POLYGON_ENV_FILE", str(poly_env))
    assert bars.credentials() == {"Authorization": "Bearer from-poly-file"}

    # Explicit ALPACA_ENV_FILE remains authoritative over Polygon env settings.
    alpaca_env = tmp_path / "alpaca.env"
    alpaca_env.write_text("APCA_API_KEY_ID=ak\nAPCA_API_SECRET_KEY=as\n", encoding="utf-8")
    monkeypatch.setenv("ALPACA_ENV_FILE", str(alpaca_env))
    assert bars.credentials() == {"APCA-API-KEY-ID": "ak", "APCA-API-SECRET-KEY": "as"}

    # Explicit MARKET_DATA_PROVIDER overrides dual-key configurations uniformly.
    monkeypatch.setenv("MARKET_DATA_PROVIDER", "polygon")
    assert market_data.resolve_provider().name == "polygon"
    monkeypatch.setenv("MARKET_DATA_PROVIDER", "alpaca")
    assert market_data.resolve_provider().name == "alpaca"

    # Incomplete Alpaca config (key without secret) falls back cleanly to Polygon.
    _clear_provider_env(monkeypatch)
    monkeypatch.setenv("APCA_API_KEY_ID", "only-key")
    monkeypatch.setenv("POLYGON_API_KEY", "poly-ok")
    assert market_data.resolve_provider().name == "polygon"

    # Explicit empty alpaca_key="" must NOT fall back to stale os.environ APCA_API_KEY_ID.
    monkeypatch.setenv("APCA_API_KEY_ID", "stale-key")
    monkeypatch.setenv("APCA_API_SECRET_KEY", "stale-secret")
    assert market_data.resolve_provider(alpaca_key="", alpaca_secret="").name == "polygon"


def test_exitlab_fetch_polygon_paginates_retries_caches_and_guards_next_url(mem_db, monkeypatch):
    _clear_provider_env(monkeypatch)
    monkeypatch.setenv("POLYGON_API_KEY", "poly-secret")
    monkeypatch.setattr(bars, "throttle", lambda: None)
    monkeypatch.setattr(market_data.time, "sleep", lambda _: None)

    start = timestamp("2026-10-16T13:30:00Z")
    end = start + 3 * MINUTE
    calls = []
    p1_tries = {"n": 0}

    def handler(request):
        calls.append((str(request.url), request.headers.get("Authorization")))
        if "cursor=page2" not in str(request.url):
            p1_tries["n"] += 1
            if p1_tries["n"] == 1:
                # Non-numeric HTTP-date Retry-After must fall back to exponential backoff, not ValueError.
                return httpx.Response(429, headers={"Retry-After": "Fri, 18 Dec 2026 07:00:00 GMT"})
            return httpx.Response(200, json={
                "results": [
                    {"t": int(start.timestamp() * 1000), "o": 100.0, "h": 101.0, "l": 99.5, "c": 100.5, "v": 500, "vw": 100.25},
                    {"t": int((start + MINUTE).timestamp() * 1000), "o": 100.5, "h": 102.0, "l": 100.0, "c": 101.5, "v": 600, "vw": 101.0},
                ],
                "next_url": "https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/minute/0/1?cursor=page2",
            })
        return httpx.Response(200, json={
            "results": [
                {"t": int((start + 2 * MINUTE).timestamp() * 1000), "o": 101.5, "h": 102.5, "l": 101.0, "c": 102.0, "v": 700, "vw": 101.8},
                # Boundary bar at exact `end` must be excluded from [start, end).
                {"t": int(end.timestamp() * 1000), "o": 102.0, "h": 103.0, "l": 101.5, "c": 102.5, "v": 800, "vw": 102.2},
            ],
        })

    client = httpx.Client(transport=httpx.MockTransport(handler))
    res = bars.fetch(mem_db, "AAPL", start, end, feed="sip", client=client)
    assert res == {"feed": "sip", "bars": 3, "cached": False, "fallback": False}
    assert len(calls) == 3
    assert all(auth == "Bearer poly-secret" for _, auth in calls)
    assert "adjusted=false" in calls[0][0]

    # Second call hits local SQLite cache with zero extra HTTP requests.
    res2 = bars.fetch(mem_db, "AAPL", start, end, feed="sip", client=client)
    assert res2 == {"feed": "sip", "bars": 3, "cached": True}
    assert len(calls) == 3

    # Polygon serves consolidated SIP tape only; refuse feed="iex" so it never poisons the iex cache.
    with pytest.raises(ValueError, match="SIP bars only"):
        bars.fetch(mem_db, "AAPL", start, end, feed="iex", client=client)

    # Cross-origin next_url must be rejected so Authorization header is never leaked.
    bad_host_client = httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={
        "results": [{"t": int(start.timestamp() * 1000), "o": 10, "h": 11, "l": 9, "c": 10.5, "v": 10}],
        "next_url": "https://evil.example/steal-token",
    })))
    with pytest.raises(ValueError, match="unexpected host"):
        bars.fetch(mem_db, "MSFT", start, end, feed="sip", client=bad_host_client)

    # Repeated next_url loop must fail loudly rather than looping forever.
    loop_url = "https://api.polygon.io/v2/aggs/ticker/NVDA/range/1/minute/0/1?cursor=same"
    loop_client = httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={
        "results": [{"t": int(start.timestamp() * 1000), "o": 10, "h": 11, "l": 9, "c": 10.5, "v": 10}],
        "next_url": loop_url,
    })))
    with pytest.raises(ValueError, match="repeated a URL"):
        bars.fetch(mem_db, "NVDA", start, end, feed="sip", client=loop_client)


def test_chart_endpoint_uses_polygon_for_intraday_daily_and_errors(monkeypatch):
    import main
    _clear_provider_env(monkeypatch)
    monkeypatch.setenv("POLYGON_API_KEY", "poly-chart-key")
    monkeypatch.setattr(main, "ALPACA_KEY", "")
    monkeypatch.setattr(main, "ALPACA_SECRET", "")

    seen_urls = []
    mode = {"fail": False}

    async def fake_fetch(client, url, params, headers, max_bars=5000):
        seen_urls.append((url, dict(params), dict(headers)))
        if mode["fail"]:
            req = httpx.Request("GET", url)
            raise httpx.HTTPStatusError("rate limited", request=req, response=httpx.Response(429, request=req))
        if "/range/1/day/" in url:
            # Polygon stamps recent daily bars at 02:00Z (prior evening in ET).
            t0 = int(datetime(2026, 12, 10, 2, 0, tzinfo=timezone.utc).timestamp() * 1000)
        else:
            t0 = int(datetime(2026, 12, 10, 14, 30, tzinfo=timezone.utc).timestamp() * 1000)
        return [{"t": t0, "o": 50.0, "h": 51.0, "l": 49.5, "c": 50.8, "v": 1200, "vw": 50.4}]

    monkeypatch.setattr(market_data.PolygonProvider, "fetch_chart_raw", staticmethod(fake_fetch))

    from fastapi.testclient import TestClient
    with TestClient(main.app) as c:
        r1 = c.get("/api/chart/SNDK/2026-12-10", params={"timeframe": "5Min", "days_back": 2})
        assert r1.status_code == 200
        body1 = r1.json()
        assert body1["ticker"] == "SNDK"
        assert body1["bars"] == [{
            "t": "2026-12-10T14:30:00Z", "o": 50.0, "h": 51.0, "l": 49.5, "c": 50.8, "v": 1200, "vw": 50.4
        }]

        r2 = c.get("/api/chart/TSLA/2026-12-10", params={"timeframe": "1Day", "days_back": 30})
        assert r2.status_code == 200
        assert r2.json()["ticker"] == "TSLA"
        assert r2.json()["bars"][0]["t"] == "2026-12-10T05:00:00Z"

        mode["fail"] = True
        r_err = c.get("/api/chart/NVDA/2026-12-10", params={"timeframe": "5Min"})
        assert r_err.status_code == 200
        assert r_err.json()["warning"] == "Polygon API error: 429"
        mode["fail"] = False

        monkeypatch.setenv("MARKET_DATA_PROVIDER", "bogus")
        r3 = c.get("/api/chart/SNDK/2026-12-10", params={"timeframe": "5Min"})
        assert r3.status_code == 200
        assert "Unsupported MARKET_DATA_PROVIDER" in r3.json()["warning"]
        monkeypatch.delenv("MARKET_DATA_PROVIDER")

    assert "/v2/aggs/ticker/SNDK/range/5/minute/" in seen_urls[0][0]
    expected_end_ms = int(
        (datetime(2026, 12, 10, 16, 0, tzinfo=ZoneInfo("America/New_York")) - timedelta(milliseconds=1))
        .astimezone(timezone.utc)
        .timestamp() * 1000
    )
    assert seen_urls[0][0].endswith(f"/{expected_end_ms}")
    assert seen_urls[0][1]["adjusted"] == "false"
    assert seen_urls[0][2] == {"Authorization": "Bearer poly-chart-key"}
    assert "/v2/aggs/ticker/TSLA/range/1/day/2026-11-11/" in seen_urls[1][0]


def test_polygon_fetch_chart_raw_retries_429_keeps_tail_and_rejects_bad_next_url(monkeypatch):
    _clear_provider_env(monkeypatch)

    async def no_sleep(_):
        return None

    monkeypatch.setattr(market_data.asyncio, "sleep", no_sleep)

    attempts = {"p1": 0}

    def handler(request):
        url = str(request.url)
        if "cursor=p2" not in url:
            attempts["p1"] += 1
            if attempts["p1"] == 1:
                return httpx.Response(429, headers={"Retry-After": "1"})
            return httpx.Response(200, json={
                "results": [{"t": 1000}, {"t": 2000}],
                "next_url": "https://api.polygon.io/v2/aggs/ticker/SNDK/range/1/minute/0/1?cursor=p2",
            })
        return httpx.Response(200, json={"results": [{"t": 3000}, {"t": 4000}]})

    async def run_ok():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            return await market_data.PolygonProvider.fetch_chart_raw(
                c, "https://api.polygon.io/v2/aggs/ticker/SNDK/range/1/minute/0/1",
                {"adjusted": "false"}, {"Authorization": "Bearer k"}, max_bars=3,
            )

    bars_out = asyncio.run(run_ok())
    assert attempts["p1"] == 2
    assert [b["t"] for b in bars_out] == [2000, 3000, 4000]

    async def run_bad(resp_json):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=resp_json))) as c:
            return await market_data.PolygonProvider.fetch_chart_raw(
                c, "https://api.polygon.io/v2/aggs/ticker/SNDK/range/1/minute/0/1",
                {}, {"Authorization": "Bearer k"},
            )

    with pytest.raises(ValueError, match="unexpected host"):
        asyncio.run(run_bad({"results": [{"t": 1000}], "next_url": "https://evil.example/leak"}))
    with pytest.raises(ValueError, match="repeated a URL"):
        asyncio.run(run_bad({
            "results": [{"t": 1000}],
            "next_url": "https://api.polygon.io/v2/aggs/ticker/SNDK/range/1/minute/0/1?cursor=loop",
        }))


def test_chart_cache_reuses_completed_past_day_and_skips_today(monkeypatch):
    _clear_provider_env(monkeypatch)
    hits = {"n": 0}
    real_async_client = httpx.AsyncClient

    def handler(_request):
        hits["n"] += 1
        t0 = int(datetime(2026, 1, 15, 14, 30, tzinfo=timezone.utc).timestamp() * 1000)
        return httpx.Response(200, json={"results": [{"t": t0, "o": 10, "h": 11, "l": 9, "c": 10.5, "v": 100}]})

    monkeypatch.setattr(
        market_data.httpx,
        "AsyncClient",
        lambda **kwargs: real_async_client(transport=httpx.MockTransport(handler), **kwargs),
    )

    provider = market_data.PolygonProvider(headers={"Authorization": "Bearer k"})
    past = "2026-01-15"
    b1 = asyncio.run(market_data.fetch_chart_bars_async(provider, "aapl", past, "5Min", 1))
    b2 = asyncio.run(market_data.fetch_chart_bars_async(provider, "AAPL", past, "5Min", 1))
    assert len(b1) == 1 and b1 == b2
    assert hits["n"] == 1  # second call served from in-memory cache (case-insensitive ticker)

    today_str = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
    asyncio.run(market_data.fetch_chart_bars_async(provider, "AAPL", today_str, "5Min", 1))
    asyncio.run(market_data.fetch_chart_bars_async(provider, "AAPL", today_str, "5Min", 1))
    assert hits["n"] == 3  # today's session is never cached


def test_registering_third_provider_works_without_touching_main_or_bars(monkeypatch):
    import main
    _clear_provider_env(monkeypatch)

    class DummyProvider:
        name = "dummy"
        headers = {"X-Dummy": "1"}
        cache_scope = "live"

        @classmethod
        def from_env(cls, **_kw):
            return cls()

        def min_interval_s(self):
            return 0.5

        def format_http_error(self, status_code):
            return f"Dummy API error: {status_code}"

        async def fetch_chart_bars(self, client, ticker, start_day, trade_day, tf, *, wide, fetch_fn=None):
            return [{"t": "2026-12-10T14:30:00Z", "o": 1, "h": 2, "l": 1, "c": 2, "v": 10, "vw": 1.5}]

    monkeypatch.setitem(market_data.PROVIDERS, "dummy", DummyProvider)
    monkeypatch.setenv("MARKET_DATA_PROVIDER", "dummy")

    from fastapi.testclient import TestClient
    with TestClient(main.app) as c:
        r = c.get("/api/chart/AAPL/2026-12-10", params={"timeframe": "5Min"})
        assert r.status_code == 200
        assert len(r.json()["bars"]) == 1
