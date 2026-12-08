"""API-level old-volume overlap behaviour: 409 refusals, audit lookups, restarts."""
from fastapi.testclient import TestClient

from app.main import create_app


def make_client(tmp_path, **kwargs):
    kwargs.setdefault("wal_path", str(tmp_path / "t.wal"))
    return TestClient(create_app(**kwargs))


def plant_old_wal(tmp_path, pairs: int = 2, tail: int = 2) -> str:
    import sys
    import pathlib

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "examples"))
    from make_overlap_wal import build

    blob, _ = build(pairs, tail)
    path = str(tmp_path / "old.wal")
    with open(path, "wb") as fh:
        fh.write(blob)
    return path


def test_old_volume_startup_refuses_overlap_but_serves_clean_and_new(tmp_path):
    wal = plant_old_wal(tmp_path)
    with TestClient(create_app(wal_path=wal)) as c:
        st = c.get("/v1/state").json()
        rec = st["recovery"]
        assert rec["records_replayed"] == 6  # 2 pairs x 2 records + 2 clean, torn ignored
        assert rec["overlapping_orders"] == 4
        assert rec["overlapping_pairs"] == 2
        assert rec["overlap_segments"] == 4  # 1-3, 4-6, 7-8, 9-10
        assert rec["torn_tail"] is True
        assert st["next_start"] == 11  # max tail 10 + 1; torn record not counted
        assert st["conflicted_order_ids"] == ["OLD-OV-0-A", "OLD-OV-0-B", "OLD-OV-1-A", "OLD-OV-1-B"]

        # GET lists direct overlaps + shared segment for the labeling station
        r = c.get("/v1/claims/OLD-OV-0-A").json()
        assert r["overlapped"] is True and r["reprint_allowed"] is False
        assert r["overlapping_orders"] == ["OLD-OV-0-B"]
        assert r["overlaps"] == [
            {"order_id": "OLD-OV-0-B", "start": 2, "end": 3, "overlap_start": 2, "overlap_end": 2}
        ]

        # re-print refused with the overlap audit in the 409 detail
        r = c.post("/v1/claims", json={"order_id": "OLD-OV-0-A", "count": 2})
        assert r.status_code == 409
        d = r.json()["detail"]
        assert d["error"] == "range_overlap"
        assert d["existing_range"] == [1, 2]
        assert d["overlapping_orders"] == ["OLD-OV-0-B"]
        assert d["overlaps"][0]["overlap_start"] == 2
        # even with a different count, the overlap reason wins
        assert c.post("/v1/claims", json={"order_id": "OLD-OV-0-A", "count": 9}).status_code == 409

        # a clean old order still gets its original range back
        r = c.post("/v1/claims", json={"order_id": "OLD-OK-0", "count": 2})
        assert r.status_code == 200 and r.json()["replayed"] is True
        assert r.json()["start"] == 7
        # and new orders start after the max recorded tail
        r = c.post("/v1/claims", json={"order_id": "NEW-1", "count": 3})
        assert r.status_code == 200 and r.json()["start"] == 11
        m = c.get("/metrics").json()
        assert m["overlap_refusals_total"] == 2
        assert m["fsync_count"] == 1  # only NEW-1 wrote


def test_second_restart_enforces_same_rules(tmp_path):
    wal = plant_old_wal(tmp_path)
    with TestClient(create_app(wal_path=wal)) as c1:
        assert c1.post("/v1/claims", json={"order_id": "NEW-1", "count": 3}).json()["start"] == 11
        assert c1.get("/v1/claims/OLD-OV-1-B").json()["overlapped"] is True
    with TestClient(create_app(wal_path=wal)) as c2:
        st = c2.get("/v1/state").json()
        # old overlaps recomputed identically, new order is durable
        assert st["conflicted_order_ids"] == sorted(
            ["OLD-OV-0-A", "OLD-OV-0-B", "OLD-OV-1-A", "OLD-OV-1-B"]
        )
        assert st["next_start"] == 14
        assert c2.post("/v1/claims", json={"order_id": "OLD-OV-0-B", "count": 2}).status_code == 409
        replay = c2.post("/v1/claims", json={"order_id": "NEW-1", "count": 3})
        assert replay.status_code == 200 and replay.json()["replayed"] is True
        newer = c2.post("/v1/claims", json={"order_id": "NEW-2", "count": 2})
        assert newer.json()["start"] == 14
        state2 = c2.get("/v1/state").json()
        assert state2["next_start"] == 16
        assert state2["recovery"]["overlapping_orders"] == 4


def test_overlap_does_not_transitively_poison_adjacent_orders(tmp_path):
    """A-B overlap directly; C starts right after B and is clean and replayable."""
    path = str(tmp_path / "t.wal")
    from app.wal import encode_record

    recs = [
        {"seq": 1, "order_id": "A", "start": 1, "count": 3, "ts": 1.0},  # 1-3
        {"seq": 2, "order_id": "B", "start": 3, "count": 3, "ts": 2.0},  # 3-5
        {"seq": 3, "order_id": "C", "start": 6, "count": 2, "ts": 3.0},  # 6-7
    ]
    with open(path, "wb") as fh:
        for r in recs:
            fh.write(encode_record(r))
    with TestClient(create_app(wal_path=path)) as c:
        assert c.get("/v1/claims/A").json()["overlapping_orders"] == ["B"]
        assert c.get("/v1/claims/C").json()["overlapping_orders"] == []
        assert c.post("/v1/claims", json={"order_id": "C", "count": 2}).json()["replayed"] is True
