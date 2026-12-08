import os

from fastapi.testclient import TestClient

from app.main import create_app


def make_client(tmp_path, **kwargs):
    kwargs.setdefault("wal_path", str(tmp_path / "t.wal"))
    return TestClient(create_app(**kwargs))


def test_claim_replay_conflict_flow(tmp_path):
    with make_client(tmp_path) as c:
        r = c.post("/v1/claims", json={"order_id": "SO-1", "count": 3, "station": "ST-01"})
        assert r.status_code == 200
        body = r.json()
        assert (body["start"], body["end"], body["count"]) == (1, 3, 3)
        assert body["replayed"] is False

        r2 = c.post("/v1/claims", json={"order_id": "SO-1", "count": 3})
        assert r2.status_code == 200
        assert r2.json()["replayed"] is True
        assert r2.json()["start"] == 1

        r3 = c.post("/v1/claims", json={"order_id": "SO-1", "count": 5})
        assert r3.status_code == 409
        detail = r3.json()["detail"]
        assert detail["error"] == "count_conflict"
        assert detail["existing_count"] == 3
        assert detail["requested_count"] == 5
        assert detail["existing_range"] == [1, 3]


def test_validation(tmp_path):
    with make_client(tmp_path) as c:
        assert c.post("/v1/claims", json={"order_id": "A", "count": 0}).status_code == 422
        assert c.post("/v1/claims", json={"order_id": "", "count": 3}).status_code == 422
        assert c.post("/v1/claims", json={"order_id": "A"}).status_code == 422


def test_restart_returns_original_range(tmp_path):
    wal = str(tmp_path / "t.wal")
    with TestClient(create_app(wal_path=wal)) as c1:
        assert c1.post("/v1/claims", json={"order_id": "A", "count": 3}).status_code == 200
    with TestClient(create_app(wal_path=wal)) as c2:
        r = c2.post("/v1/claims", json={"order_id": "A", "count": 3})
        assert r.json()["replayed"] is True
        assert r.json()["start"] == 1
        r2 = c2.post("/v1/claims", json={"order_id": "B", "count": 2})
        assert r2.json()["start"] == 4
        st = c2.get("/v1/state").json()
        assert st["recovery"]["records_replayed"] == 1  # only A was durable at restart
        assert st["recovery"]["torn_tail"] is False
        # recovery timing and compact state view are exposed for ops checks
        assert isinstance(st["recovery"]["recovery_ms"], float)
        assert c2.get("/v1/state?include_orders=false").json()["orders_total"] == 2
        assert "orders" not in c2.get("/v1/state?include_orders=false").json()


def test_crash_injection_requires_flag_and_header(tmp_path, monkeypatch):
    exits = []
    monkeypatch.setattr(os, "_exit", lambda code: exits.append(code))

    # injection disabled -> header is ignored
    with make_client(tmp_path, enable_crash_injection=False) as c:
        r = c.post("/v1/claims", json={"order_id": "A", "count": 1}, headers={"X-Inject-Crash": "after-fsync"})
        assert r.status_code == 200
        assert exits == []

    # injection enabled -> os._exit(1) fires after the claim is durable
    with make_client(tmp_path, enable_crash_injection=True) as c:
        r = c.post("/v1/claims", json={"order_id": "B", "count": 1}, headers={"X-Inject-Crash": "after-fsync"})
        assert exits == [1]


def test_metrics_and_fsync_delay_admin(tmp_path):
    with make_client(tmp_path) as c:
        c.post("/v1/claims", json={"order_id": "A", "count": 2, "station": "ST-01"})
        c.post("/v1/claims", json={"order_id": "A", "count": 2})
        c.post("/v1/claims", json={"order_id": "A", "count": 9})
        m = c.get("/metrics").json()
        assert m["fsync_count"] == 1
        assert m["claims_total"] == 2
        assert m["replays_total"] == 1
        assert m["conflicts_total"] == 1
        assert m["recent_claims"][0]["station"] == "ST-01"

        r = c.post("/admin/fsync-delay", json={"ms": 50})
        assert r.json() == {"old_ms": 0, "new_ms": 50}
        assert c.get("/metrics").json()["wal"]["fsync_delay_ms"] == 50
