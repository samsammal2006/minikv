"""On-disk record format.

Layout (big-endian), 29-byte header followed by key and value::

    +--------+-----------+-----------+-------+---------+---------+-----+-------+
    | crc32  | timestamp | expire_at | flags | key_len | val_len | key | value |
    | 4 B    | 8 B (ms)  | 8 B (ms)  | 1 B   | 4 B     | 4 B     |     |       |
    +--------+-----------+-----------+-------+---------+---------+-----+-------+

``crc32`` covers every byte after the crc field (header remainder, key, value).
``expire_at`` is an absolute epoch-millisecond deadline, 0 meaning "no TTL".

Flags:
    TOMBSTONE (0x01) - the key was deleted; value is empty.
    BATCH     (0x02) - container record: key is empty and the value is a
                       concatenation of ordinary records. One CRC protects the
                       whole container, so a batch is all-or-nothing on disk.
"""
from __future__ import annotations

import struct
import zlib
from typing import Iterator, List, Tuple

from .errors import CorruptionError

HEADER = struct.Struct(">IQQBII")
HEADER_SIZE = HEADER.size  # 29
_CRC_PREFIX = struct.Struct(">I")

FLAG_TOMBSTONE = 0x01
FLAG_BATCH = 0x02

MAX_KEY_SIZE = 1 << 16          # 64 KiB
MAX_VALUE_SIZE = 1 << 30        # 1 GiB per value (sanity bound; also guards recovery)
MAX_BATCH_SIZE = 1 << 31        # container records may hold many values


def record_size(key_len: int, val_len: int) -> int:
    return HEADER_SIZE + key_len + val_len


def encode_record(key: bytes, value: bytes, timestamp_ms: int, expire_ms: int = 0, flags: int = 0) -> bytes:
    body = struct.pack(">QQBII", timestamp_ms, expire_ms, flags, len(key), len(value)) + key + value
    return _CRC_PREFIX.pack(zlib.crc32(body) & 0xFFFFFFFF) + body


def encode_batch(records: List[bytes], timestamp_ms: int) -> bytes:
    """Wrap already-encoded records into one atomic container record."""
    return encode_record(b"", b"".join(records), timestamp_ms, 0, FLAG_BATCH)


class Record:
    """A decoded record."""

    __slots__ = ("timestamp", "expire", "flags", "key", "value")

    def __init__(self, timestamp: int, expire: int, flags: int, key: bytes, value: bytes):
        self.timestamp = timestamp
        self.expire = expire
        self.flags = flags
        self.key = key
        self.value = value

    @property
    def is_tombstone(self) -> bool:
        return bool(self.flags & FLAG_TOMBSTONE)

    @property
    def is_batch(self) -> bool:
        return bool(self.flags & FLAG_BATCH)


def decode_record(buf, offset: int = 0) -> Tuple[Record, int]:
    """Decode and verify the record at ``offset``. Returns (record, total_length).

    Raises CorruptionError on truncation, impossible lengths or CRC mismatch.
    """
    end_of_header = offset + HEADER_SIZE
    if len(buf) < end_of_header:
        raise CorruptionError("truncated record header")
    crc, ts, exp, flags, klen, vlen = HEADER.unpack_from(buf, offset)
    limit = MAX_BATCH_SIZE if flags & FLAG_BATCH else MAX_VALUE_SIZE
    if klen > MAX_KEY_SIZE or vlen > limit:
        raise CorruptionError("implausible record lengths")
    end = end_of_header + klen + vlen
    if len(buf) < end:
        raise CorruptionError("truncated record body")
    view = memoryview(buf)
    try:
        if zlib.crc32(view[offset + 4:end]) & 0xFFFFFFFF != crc:
            raise CorruptionError("CRC mismatch")
    finally:
        view.release()
    key = bytes(buf[end_of_header:end_of_header + klen])
    value = bytes(buf[end_of_header + klen:end])
    return Record(ts, exp, flags, key, value), end - offset


def iter_batch(value: bytes) -> Iterator[Tuple[int, int, Record]]:
    """Yield (relative_offset, length, record) for each record inside a batch value."""
    pos = 0
    while pos < len(value):
        rec, n = decode_record(value, pos)
        if rec.flags & FLAG_BATCH:
            raise CorruptionError("nested batch record")
        yield pos, n, rec
        pos += n
