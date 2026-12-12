"""Segment files: append-only data files with reference counting.

A Segment object owns one file descriptor. Readers ``acquire`` a reference before
reading and ``release`` afterwards; ``retire`` marks the segment as obsolete and
the descriptor is closed only when the last reader is gone. Because POSIX keeps an
unlinked/replaced file alive while a descriptor is open, an in-flight read or an
open snapshot keeps working even after compaction replaced the file on disk.
"""
from __future__ import annotations

import os
import threading
from typing import List, Optional, Tuple

_O_BINARY = getattr(os, "O_BINARY", 0)
# Windows has no os.pread. MINIKV_FORCE_PORTABLE_IO=1 forces the portable path so it can be tested anywhere.
_HAS_PREAD = hasattr(os, "pread") and not os.environ.get("MINIKV_FORCE_PORTABLE_IO")

# (key, offset, length, expire_ms, flags) - kept in memory for the active segment so
# a hint file can be written when it is sealed without rescanning the data.
HintEntry = Tuple[bytes, int, int, int, int]


def data_name(seg_id: int) -> str:
    return f"{seg_id:08d}.data"


def hint_name(seg_id: int) -> str:
    return f"{seg_id:08d}.hint"


class Segment:
    def __init__(self, seg_id: int, path: str, writable: bool):
        self.id = seg_id
        self.path = path
        self.writable = writable
        flags = os.O_RDWR | os.O_CREAT | os.O_APPEND if writable else os.O_RDONLY
        self.fd = os.open(path, flags | _O_BINARY, 0o644)
        self.size = os.fstat(self.fd).st_size
        self.hint_entries: Optional[List[HintEntry]] = [] if writable else None
        self._refs = 0
        self._retired = False
        self._closed = False
        self._lock = threading.Lock()
        # Without pread, reads must seek; the fd's position is shared with appends, so every
        # seek+read and every append of this segment is serialised by this lock.
        self._io_lock = threading.Lock()
        self.delete_path_on_close: Optional[str] = None
        self.delete_hint_on_close: Optional[str] = None

    # ---- reference counting -------------------------------------------------
    def acquire(self) -> bool:
        with self._lock:
            if self._closed:
                return False
            self._refs += 1
            return True

    def release(self) -> None:
        with self._lock:
            self._refs -= 1
            if self._retired and self._refs <= 0:
                self._close_locked()

    def retire(self, delete_data: bool = False, delete_hint: Optional[str] = None) -> None:
        """Mark obsolete. The fd closes once no reader holds a reference."""
        with self._lock:
            self._retired = True
            if delete_data:
                self.delete_path_on_close = self.path
            self.delete_hint_on_close = delete_hint
            if self._refs <= 0:
                self._close_locked()

    def close(self) -> None:
        with self._lock:
            self._close_locked()

    def _close_locked(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            os.close(self.fd)
        except OSError:
            pass
        for p in (self.delete_path_on_close, self.delete_hint_on_close):
            if p:
                try:
                    os.unlink(p)
                except FileNotFoundError:
                    pass
                except OSError:
                    pass

    # ---- I/O ------------------------------------------------------------------
    def read_at(self, offset: int, length: int) -> bytes:
        if _HAS_PREAD:
            data = os.pread(self.fd, length, offset)
            # pread may legally return fewer bytes; loop for the remainder.
            while len(data) < length:
                more = os.pread(self.fd, length - len(data), offset + len(data))
                if not more:
                    break
                data += more
            return data
        with self._io_lock:  # portable path (Windows)
            os.lseek(self.fd, offset, os.SEEK_SET)
            chunks = []
            remaining = length
            while remaining > 0:
                chunk = os.read(self.fd, remaining)
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
            return b"".join(chunks)

    def append(self, data: bytes) -> int:
        """Append ``data``; returns the offset it was written at. On failure the
        file is truncated back so no partial record is left behind."""
        if _HAS_PREAD:
            return self._append(data)
        with self._io_lock:
            return self._append(data)

    def _append(self, data: bytes) -> int:
        start = self.size
        view = memoryview(data)
        written = 0
        try:
            while written < len(data):
                written += os.write(self.fd, view[written:])
        except BaseException:
            try:
                os.ftruncate(self.fd, start)
            except OSError:
                pass
            raise
        finally:
            view.release()
        self.size = start + len(data)
        return start

    def sync(self) -> None:
        os.fsync(self.fd)

    def truncate(self, size: int) -> None:
        os.ftruncate(self.fd, size)
        self.size = size
