import os

from app.wal import Wal, encode_record, scan


def rec(i: int) -> dict:
    return {"seq": i, "order_id": f"O-{i}", "start": i * 10, "count": 3, "ts": 1.0}


def test_roundtrip(tmp_path):
    path = str(tmp_path / "a.wal")
    w = Wal(path)
    w.open()
    for i in range(1, 4):
        w.append(rec(i))
    w.close()
    r = scan(path)
    assert not r.torn_tail
    assert len(r.records) == 3
    assert r.records[1]["order_id"] == "O-2"
    assert r.valid_bytes == r.file_bytes == os.path.getsize(path)


def test_missing_file_scans_clean(tmp_path):
    r = scan(str(tmp_path / "nope.wal"))
    assert r.records == [] and not r.torn_tail and r.valid_bytes == 0


def test_torn_tail_detected_and_truncated_on_open(tmp_path):
    path = str(tmp_path / "a.wal")
    w = Wal(path)
    w.open()
    w.append(rec(1))
    w.append(rec(2))
    w.close()
    good_size = os.path.getsize(path)

    # simulate a crash mid-write: only part of the third record lands
    half = encode_record(rec(3))[:13]
    with open(path, "ab") as fh:
        fh.write(half)

    r = scan(path)
    assert r.torn_tail
    assert len(r.records) == 2  # the half record does not count
    assert r.valid_bytes == good_size

    # opening with truncation removes the garbage; appends continue cleanly
    w2 = Wal(path)
    w2.open(truncate_to=r.valid_bytes)
    assert os.path.getsize(path) == good_size
    w2.append(rec(3))
    w2.close()
    r2 = scan(path)
    assert not r2.torn_tail
    assert len(r2.records) == 3


def test_crc_mismatch_is_treated_as_torn(tmp_path):
    path = str(tmp_path / "a.wal")
    w = Wal(path)
    w.open()
    w.append(rec(1))
    w.append(rec(2))
    w.close()
    good_size = os.path.getsize(path)

    blob = bytearray(encode_record(rec(3)))
    blob[8] ^= 0xFF  # flip a payload bit -> CRC mismatch
    with open(path, "ab") as fh:
        fh.write(bytes(blob))

    r = scan(path)
    assert r.torn_tail
    assert len(r.records) == 2
    assert r.valid_bytes == good_size


def test_garbage_magic_is_torn(tmp_path):
    path = tmp_path / "a.wal"
    path.write_bytes(b"XX\x00\x00\x00\x10garbage")
    r = scan(str(path))
    assert r.torn_tail
    assert r.records == []
    assert r.valid_bytes == 0
