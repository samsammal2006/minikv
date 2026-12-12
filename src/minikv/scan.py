"""Sequential segment scanner used for crash recovery and verification."""
from __future__ import annotations

import mmap
import os
import zlib
from dataclasses import dataclass, field
from typing import List, Optional, Tuple

from .errors import CorruptionError
from .record import (FLAG_BATCH, FLAG_TOMBSTONE, HEADER, HEADER_SIZE, MAX_BATCH_SIZE, MAX_KEY_SIZE,
                     MAX_VALUE_SIZE, iter_batch)

Entry = Tuple[bytes, int, int, int, int]  # key, offset, length, expire, flags
_KNOWN_FLAGS = FLAG_BATCH | FLAG_TOMBSTONE


@dataclass
class ScanResult:
    entries: List[Entry] = field(default_factory=list)
    valid_end: int = 0          # offset just past the last fully valid record
    size: int = 0               # file size at scan time
    error: Optional[str] = None  # why scanning stopped before EOF, if it did

    @property
    def clean(self) -> bool:
        return self.error is None and self.valid_end == self.size


def scan_segment(path: str) -> ScanResult:
    """Validate every record (CRC included) and return the entries found.

    Scanning stops at the first invalid record; everything before it is returned.
    Batch containers are flattened: each inner record becomes an entry whose offset
    points at the standalone inner record.
    """
    size = os.path.getsize(path)
    result = ScanResult(size=size)
    if size == 0:
        return result
    with open(path, "rb") as f:
        mm = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
    view = memoryview(mm)
    entries = result.entries
    pos = 0
    try:
        while pos < size:
            if size - pos < HEADER_SIZE:
                result.error = "truncated record header"
                break
            crc, _ts, expire, flags, klen, vlen = HEADER.unpack_from(mm, pos)
            if flags & ~_KNOWN_FLAGS:
                result.error = "unknown flags"
                break
            limit = MAX_BATCH_SIZE if flags & FLAG_BATCH else MAX_VALUE_SIZE
            if klen > MAX_KEY_SIZE or vlen > limit:
                result.error = "implausible record lengths"
                break
            end = pos + HEADER_SIZE + klen + vlen
            if end > size:
                result.error = "truncated record body"
                break
            if zlib.crc32(view[pos + 4:end]) & 0xFFFFFFFF != crc:
                result.error = "CRC mismatch"
                break
            kstart = pos + HEADER_SIZE
            if flags & FLAG_BATCH:
                inner = mm[kstart + klen:end]
                try:
                    for rel, n, rec in iter_batch(inner):
                        entries.append((rec.key, kstart + klen + rel, n, rec.expire, rec.flags))
                except CorruptionError as exc:
                    result.error = f"bad batch contents: {exc}"
                    break
            else:
                entries.append((mm[kstart:kstart + klen], pos, end - pos, expire, flags))
            pos = end
        result.valid_end = pos
    finally:
        view.release()
        mm.close()
    return result
