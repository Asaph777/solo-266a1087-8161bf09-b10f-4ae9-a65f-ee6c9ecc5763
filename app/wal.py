"""Write-ahead log for barcode-range allocations.

Record layout (all integers big-endian)::

    MAGIC  2 bytes   b"WL"
    LEN    4 bytes   payload length in bytes
    DATA   LEN bytes JSON payload (UTF-8)
    CRC    4 bytes   CRC-32 of DATA

Recovery scans records sequentially and stops at the first incomplete or
corrupt record. The valid prefix is kept; the torn tail is truncated on
open so later appends never build on top of garbage. A range counts as
issued if and only if its record is complete and fsync'd.
"""
from __future__ import annotations

import json
import os
import struct
import time
import zlib
from dataclasses import dataclass

MAGIC = b"WL"
_HEADER = struct.Struct(">2sI")  # magic + payload length
_CRC = struct.Struct(">I")
MAX_PAYLOAD = 1 << 20  # 1 MiB sanity bound, anything larger is treated as torn


class WalError(Exception):
    pass


def encode_record(record: dict) -> bytes:
    payload = json.dumps(record, separators=(",", ":"), sort_keys=True).encode("utf-8")
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return _HEADER.pack(MAGIC, len(payload)) + payload + _CRC.pack(crc)


@dataclass(frozen=True)
class ScanResult:
    records: list[dict]
    valid_bytes: int  # length of the clean prefix
    file_bytes: int  # total file size seen during the scan
    torn_tail: bool  # file ends with an incomplete/corrupt record


def scan(path: str) -> ScanResult:
    """Parse the WAL, tolerating a torn record at the tail."""
    try:
        with open(path, "rb") as fh:
            data = fh.read()
    except FileNotFoundError:
        return ScanResult([], 0, 0, False)

    records: list[dict] = []
    off = 0
    size = len(data)
    torn = False
    while off < size:
        if off + _HEADER.size > size:
            torn = True
            break
        magic, length = _HEADER.unpack_from(data, off)
        if magic != MAGIC or length > MAX_PAYLOAD:
            torn = True
            break
        end = off + _HEADER.size + length + _CRC.size
        if end > size:
            torn = True
            break
        payload = data[off + _HEADER.size : off + _HEADER.size + length]
        (crc_stored,) = _CRC.unpack_from(data, off + _HEADER.size + length)
        if zlib.crc32(payload) & 0xFFFFFFFF != crc_stored:
            torn = True
            break
        try:
            records.append(json.loads(payload.decode("utf-8")))
        except (UnicodeDecodeError, json.JSONDecodeError):
            torn = True
            break
        off = end
    return ScanResult(records, off, size, torn)


class Wal:
    """Append-only log. Every append is flushed and fsync'd before returning."""

    def __init__(self, path: str, fsync_delay_ms: int = 0):
        self.path = path
        # Test/demo hook: extra sleep before fsync to simulate a slow disk.
        self.fsync_delay_ms = fsync_delay_ms
        self._fh = None

    def open(self, truncate_to: int | None = None) -> None:
        directory = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(directory, exist_ok=True)
        existed = os.path.exists(self.path)
        if truncate_to is not None and existed and truncate_to < os.path.getsize(self.path):
            with open(self.path, "r+b") as fh:
                fh.truncate(truncate_to)
                fh.flush()
                os.fsync(fh.fileno())
        self._fh = open(self.path, "ab")
        if not existed:
            # fsync the directory so the file entry itself survives a crash
            dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)

    def append(self, record: dict) -> float:
        """Append one record and fsync. Returns the fsync duration in ms."""
        if self._fh is None:
            raise WalError("WAL is not open")
        buf = encode_record(record)
        self._fh.write(buf)
        self._fh.flush()
        if self.fsync_delay_ms:
            time.sleep(self.fsync_delay_ms / 1000.0)
        t0 = time.perf_counter()
        os.fsync(self._fh.fileno())
        return (time.perf_counter() - t0) * 1000.0

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None
