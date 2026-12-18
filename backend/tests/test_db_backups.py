"""Rotating pre-mutation SQLite backups and atomic vertical-spread CSV imports."""
import json
import sqlite3
import sys
import threading
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

TOS_CSV = (
    "Account Statement\n\nCash Balance\n"
    "DATE,TIME,TYPE,REF #,DESCRIPTION,Misc Fees,Commissions & Fees,AMOUNT,BALANCE\n"
    '11/4/26,10:00:00,TRD,="1",BOT +100 AAPL @200.00,,,"-20,000.00","1"\n'
    '11/4/26,10:05:00,TRD,="2",SOLD -100 AAPL @201.00,-0.50,,"20,100.00","1"\n'
)

TOS_VERTICAL_OPEN = (
    "Account Statement\n\nCash Balance\n"
    "DATE,TIME,TYPE,REF #,DESCRIPTION,Misc Fees,Commissions & Fees,AMOUNT,BALANCE\n"
    '3/10/26,09:52:14,TRD,="1",SOLD -1 VERTICAL MSFT 100 (Weeklys) 10 MAR 26 410/405 PUT @2.10 CBOE,-0.03,-1.30,210.00,"1"\n'
)

TOS_VERTICAL_CLOSE = (
    "Account Statement\n\nCash Balance\n"
    "DATE,TIME,TYPE,REF #,DESCRIPTION,Misc Fees,Commissions & Fees,AMOUNT,BALANCE\n"
    '3/10/26,10:06:41,TRD,="2",BOT +1 VERTICAL MSFT 100 (Weeklys) 10 MAR 26 410/405 PUT @1.95 CBOE,-0.02,-1.30,-195.00,"1"\n'
)

TOS_VERTICAL_OPEN_2 = (
    "Account Statement\n\nCash Balance\n"
    "DATE,TIME,TYPE,REF #,DESCRIPTION,Misc Fees,Commissions & Fees,AMOUNT,BALANCE\n"
    '3/10/26,11:21:03,TRD,="3",SOLD -1 VERTICAL NVDA 100 10 MAR 26 182.5/180 PUT @.95 CBOE,-0.03,-1.30,95.00,"1"\n'
)

TOS_VERTICAL_CLOSE_2 = (
    "Account Statement\n\nCash Balance\n"
    "DATE,TIME,TYPE,REF #,DESCRIPTION,Misc Fees,Commissions & Fees,AMOUNT,BALANCE\n"
    '3/10/26,11:47:38,TRD,="4",BOT +1 VERTICAL NVDA 100 10 MAR 26 182.5/180 PUT @.70 MIAX,-0.02,-1.30,-70.00,"1"\n'
)


@pytest.fixture
def client(tmp_path, monkeypatch):
    db = tmp_path / "journal.db"
    monkeypatch.setenv("DATABASE_PATH", str(db))
    (tmp_path / "uploads").mkdir()
    monkeypatch.setenv("UPLOAD_DIR", str(tmp_path / "uploads"))
    for name in ("database", "main", "edge_sync", "trade_store", "library"):
        sys.modules.pop(name, None)
    import database
    database.DB_PATH = str(db)
    import main
    import edge_sync
    edge_sync.DB_PATH = str(db)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    from fastapi.testclient import TestClient
    with TestClient(main.app) as c:
        c.db = str(db)
        conn = sqlite3.connect(c.db)
        for i, name in ((1, "Main"), (2, "Second")):
            conn.execute("INSERT OR IGNORE INTO accounts (id, name, type) VALUES (?, ?, 'day_trading')", (i, name))
        conn.commit()
        conn.close()
        yield c


def test_backup_db_rotates_and_skips_in_memory(client):
    import database
    mem = sqlite3.connect(":memory:")
    try:
        assert database.backup_db(mem, "test") is None
    finally:
        mem.close()

    conn = database.get_db()
    try:
        names = [database.backup_db(conn, "demo", keep=2) for _ in range(4)]
        assert all(names)
    finally:
        conn.close()
    folder = Path(client.db).parent / "backups"
    kept = sorted(folder.glob("journal.demo-*.db"))
    assert len(kept) == 2


def test_backup_db_with_open_transaction_completes_and_snapshots_committed_state(client):
    import database
    conn = database.get_db()
    try:
        conn.execute("INSERT INTO accounts (id, name, type) VALUES (99, 'Uncommitted', 'day_trading')")
        assert conn.in_transaction

        result = {}

        def run():
            result["name"] = database.backup_db(conn, "tx")

        t = threading.Thread(target=run)
        t.start()
        t.join(timeout=5.0)
        assert not t.is_alive(), "backup_db deadlocked on an open write transaction"
        assert result["name"]

        snap = sqlite3.connect(Path(client.db).parent / "backups" / result["name"])
        try:
            ids = {r[0] for r in snap.execute("SELECT id FROM accounts").fetchall()}
            assert 99 not in ids
            assert {1, 2} <= ids
        finally:
            snap.close()
        conn.rollback()
    finally:
        conn.close()


def test_backup_db_removes_partial_file_on_error(client, monkeypatch):
    import database

    real_connect = sqlite3.connect

    class FailingSource:
        def __init__(self, inner):
            self._inner = inner

        def execute(self, *args, **kwargs):
            return self._inner.execute(*args, **kwargs)

        def backup(self, dst):
            raise sqlite3.OperationalError("simulated disk full")

        def close(self):
            self._inner.close()

    def fake_connect(path, *args, **kwargs):
        c = real_connect(path, *args, **kwargs)
        if str(path) == str(client.db):
            return FailingSource(c)
        return c

    conn = database.get_db()
    try:
        monkeypatch.setattr(database.sqlite3, "connect", fake_connect)
        with pytest.raises(sqlite3.OperationalError, match="disk full"):
            database.backup_db(conn, "broken")
    finally:
        conn.close()

    assert list((Path(client.db).parent / "backups").glob("journal.broken-*.db")) == []


def test_import_csv_creates_preimport_backup_only_when_writing(client):
    backups_dir = Path(client.db).parent / "backups"
    r1 = client.post(
        "/api/import-csv",
        data={"account_id": "1", "broker": "thinkorswim"},
        files={"file": ("s.csv", TOS_CSV.encode(), "text/csv")},
    )
    assert r1.status_code == 200
    assert r1.json()["imported"] == 1
    first_backups = list(backups_dir.glob("journal.preimport-*.db"))
    assert len(first_backups) == 1

    # Re-importing the exact same CSV skips every fill and should not churn another backup.
    r2 = client.post(
        "/api/import-csv",
        data={"account_id": "1", "broker": "thinkorswim"},
        files={"file": ("s.csv", TOS_CSV.encode(), "text/csv")},
    )
    assert r2.status_code == 200
    assert r2.json()["imported"] == 0
    assert len(list(backups_dir.glob("journal.preimport-*.db"))) == 1


def test_vertical_only_close_backs_up_preclose_state_and_rolls_back_on_error(client, monkeypatch):
    import main

    backups_dir = Path(client.db).parent / "backups"
    r1 = client.post(
        "/api/import-csv",
        data={"account_id": "1", "broker": "thinkorswim"},
        files={"file": ("open.csv", TOS_VERTICAL_OPEN.encode(), "text/csv")},
    )
    assert r1.status_code == 200
    assert len(list(backups_dir.glob("journal.preimport-*.db"))) == 1

    # Closing an existing open vertical updates the row in place (imported == 0), so it must
    # still create a preimport backup holding the pre-close (1-execution) vertical state.
    r2 = client.post(
        "/api/import-csv",
        data={"account_id": "1", "broker": "thinkorswim"},
        files={"file": ("close.csv", TOS_VERTICAL_CLOSE.encode(), "text/csv")},
    )
    assert r2.status_code == 200
    assert r2.json()["imported"] == 0
    backups = sorted(backups_dir.glob("journal.preimport-*.db"))
    assert len(backups) == 2

    snap = sqlite3.connect(backups[-1])
    try:
        snap_execs = json.loads(snap.execute("SELECT executions FROM trades WHERE ticker='MSFT'").fetchone()[0])
        assert len(snap_execs) == 1
    finally:
        snap.close()

    live = client.get("/api/trades", params={"account_id": 1}).json()
    assert len(live[0]["executions"]) == 2
    assert live[0]["net_pnl"] == 12.35

    # If a later step in _import_parsed raises, the in-place vertical update must roll back too.
    r3 = client.post(
        "/api/import-csv",
        data={"account_id": "1", "broker": "thinkorswim"},
        files={"file": ("open2.csv", TOS_VERTICAL_OPEN_2.encode(), "text/csv")},
    )
    assert r3.status_code == 200

    def boom(*args, **kwargs):
        raise RuntimeError("boom after vertical merge")

    monkeypatch.setattr(main, "_replace_regrouped_trades", boom)
    with pytest.raises(RuntimeError, match="boom after vertical merge"):
        client.post(
            "/api/import-csv",
            data={"account_id": "1", "broker": "thinkorswim"},
            files={"file": ("close2.csv", TOS_VERTICAL_CLOSE_2.encode(), "text/csv")},
        )

    nvda = [t for t in client.get("/api/trades", params={"account_id": 1}).json() if t["ticker"] == "NVDA"][0]
    assert len(nvda["executions"]) == 1


def test_delete_trade_backs_up_trade_and_notes_first(client):
    r_imp = client.post(
        "/api/import-csv",
        data={"account_id": "1", "broker": "thinkorswim"},
        files={"file": ("s.csv", TOS_CSV.encode(), "text/csv")},
    )
    assert r_imp.status_code == 200
    trade = client.get("/api/trades", params={"account_id": 1}).json()[0]
    r_an = client.patch(
        f"/api/trades/{trade['trade_group']}/analysis",
        params={"account_id": 1},
        json={"notes": "keep me safe"},
    )
    assert r_an.status_code == 200

    r_del = client.delete(f"/api/trades/{trade['id']}")
    assert r_del.status_code == 200
    assert client.get("/api/trades", params={"account_id": 1}).json() == []

    backups = sorted((Path(client.db).parent / "backups").glob("journal.predelete-trade-*.db"))
    assert len(backups) == 1
    snap = sqlite3.connect(backups[0])
    try:
        assert snap.execute("SELECT COUNT(*) FROM trades").fetchone()[0] == 1
        assert snap.execute("SELECT notes FROM trade_analysis").fetchone()[0] == "keep me safe"
    finally:
        snap.close()


def test_delete_account_uses_rotating_backups_folder(client):
    r = client.delete("/api/accounts/2")
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is True
    assert body["backup"].startswith("journal.predelete-account2-")
    assert (Path(client.db).parent / "backups" / body["backup"]).is_file()
