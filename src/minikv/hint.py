"""Hint files: a compact per-segment key directory that avoids re-reading values.

Layout::

    magic "MKVH" | version u8 | entries... | count u64 | data_size u64 | crc32 u32

entry: expire u64 | flags u8 | offset u64 | length u32 | key_len u32 | key

The trailer's ``data_size`` must equal the size of the data file the hint
describes; any mismatch (or CRC failure) makes the hint unusable and recovery
falls back to scanning the segment. A hint only describes *where* records are, it
does not re-verify value CRCs - those are checked at read time (and by ``verify()``).
"""
from __future__ import annotations

import os
import struct
import zlib
from typing import Iterable, List, Optional, Tuple

MAGIC = b"MKVH"
VERSION = 1
_ENTRY = struct.Struct(">QBQII")
_TRAILER = struct.Struct(">QQI")


def write_hint(path: str, entries: Iterable[Tuple[bytes, int, int, int, int]], data_size: int, fsync: bool = True) -> None:
    """Write atomically (tmp + rename). ``entries`` are (key, offset, length, expire, flags)."""
    parts = [MAGIC + bytes([VERSION])]
    count = 0
    for key, offset, length, expire, flags in entries:
        parts.append(_ENTRY.pack(expire, flags, offset, length, len(key)))
        parts.append(key)
        count += 1
    body = b"".join(parts)
    trailer_wo_crc = struct.pack(">QQ", count, data_size)
    crc = zlib.crc32(body + trailer_wo_crc) & 0xFFFFFFFF
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(body)
        f.write(trailer_wo_crc)
        f.write(struct.pack(">I", crc))
        f.flush()
        if fsync:
            os.fsync(f.fileno())
    os.replace(tmp, path)


def read_hint(path: str, expected_data_size: int) -> Optional[List[Tuple[bytes, int, int, int, int]]]:
    """Return entries (key, offset, length, expire, flags) or None if missing/invalid/stale."""
    try:
        with open(path, "rb") as f:
            raw = f.read()
    except FileNotFoundError:
        return None
    except OSError:
        return None
    if len(raw) < len(MAGIC) + 1 + _TRAILER.size or raw[:4] != MAGIC or raw[4] != VERSION:
        return None
    body_end = len(raw) - _TRAILER.size
    count, data_size, crc = _TRAILER.unpack_from(raw, body_end)
    if data_size != expected_data_size:
        return None
    if zlib.crc32(memoryview(raw)[:body_end + 16]) & 0xFFFFFFFF != crc:
        return None
    entries: List[Tuple[bytes, int, int, int, int]] = []
    pos = 5
    try:
        for _ in range(count):
            expire, flags, offset, length, klen = _ENTRY.unpack_from(raw, pos)
            pos += _ENTRY.size
            if pos + klen > body_end:
                return None
            entries.append((bytes(raw[pos:pos + klen]), offset, length, expire, flags))
            pos += klen
    except struct.error:
        return None
    if pos != body_end:
        return None
    return entries
