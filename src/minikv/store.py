"""MiniKV: a Bitcask-style, crash-safe, persistent key-value store.

See DESIGN.md for the reasoning behind every decision. In short:

* all writes are appended to the *active* segment file; sealed segments are immutable
* an in-memory dict maps key -> (segment, offset, length, expire_ms)
* startup rebuilds the dict from hint files (fast) or by scanning segments (safe)
* compaction copies live records into fresh segments and swaps them in atomically
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
import zlib
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterator, List, Optional, Tuple, Union

try:  # POSIX directory lock
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore
try:  # Windows directory lock
    import msvcrt
except ImportError:
    msvcrt = None  # type: ignore

_O_BINARY = getattr(os, "O_BINARY", 0)

from .errors import ClosedError, CorruptionError, StoreLockedError
from .hint import read_hint, write_hint
from .options import FsyncPolicy, Options, RecoveryMode
from .record import (FLAG_TOMBSTONE, HEADER_SIZE, MAX_BATCH_SIZE, MAX_KEY_SIZE, MAX_VALUE_SIZE,
                     decode_record, encode_batch, encode_record)
from .rwlock import RWLock
from .scan import scan_segment
from .segment import Segment, data_name, hint_name

log = logging.getLogger("minikv")

KeyLike = Union[bytes, bytearray, memoryview, str]
ValueLike = Union[bytes, bytearray, memoryview, str]

# index entry layout: (segment, offset, length, expire_ms)
_SEG, _OFF, _LEN, _EXP = 0, 1, 2, 3
Entry = Tuple[Segment, int, int, int]

MANIFEST = "MERGE_MANIFEST"
LOCKFILE = "LOCK"


def _to_bytes(x: Union[KeyLike, ValueLike], what: str) -> bytes:
    if isinstance(x, bytes):
        return x
    if isinstance(x, str):
        return x.encode("utf-8")
    if isinstance(x, (bytearray, memoryview)):
        return bytes(x)
    raise TypeError(f"{what} must be bytes or str, not {type(x).__name__}")


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:  # pragma: no cover - e.g. Windows
        return
    try:
        os.fsync(fd)
    except OSError:  # pragma: no cover
        pass
    finally:
        os.close(fd)


@dataclass
class RecoveryReport:
    segments: int = 0
    hints_used: int = 0
    segments_scanned: int = 0
    records: int = 0
    truncated_bytes: int = 0
    expired_dropped: int = 0
    duration_s: float = 0.0
    finished_interrupted_merge: bool = False
    warnings: List[str] = field(default_factory=list)


@dataclass
class CompactionResult:
    segments_before: int
    segments_after: int
    bytes_before: int
    bytes_after: int
    live_keys: int
    duration_s: float

    @property
    def reclaimed_bytes(self) -> int:
        return self.bytes_before - self.bytes_after


class WriteBatch:
    """An ordered group of puts/deletes applied atomically by ``MiniKV.write``.

    Also usable as a context manager obtained from ``MiniKV.batch()``; it commits on
    clean exit and discards the batch if the block raised.
    """

    def __init__(self, store: Optional["MiniKV"] = None):
        self._store = store
        self.ops: List[Tuple[bytes, Optional[bytes], Optional[float]]] = []

    def put(self, key: KeyLike, value: ValueLike, ttl: Optional[float] = None) -> "WriteBatch":
        self.ops.append((_to_bytes(key, "key"), _to_bytes(value, "value"), ttl))
        return self

    def delete(self, key: KeyLike) -> "WriteBatch":
        self.ops.append((_to_bytes(key, "key"), None, None))
        return self

    def __len__(self) -> int:
        return len(self.ops)

    def __enter__(self) -> "WriteBatch":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc_type is None and self._store is not None:
            self._store.write(self)


class Snapshot:
    """A point-in-time, consistent view of (a subset of) the keyspace.

    Holds references on the segments it needs, so later overwrites, deletes and even
    compaction cannot change or remove what the snapshot sees. Close it (or use
    ``with``) to let obsolete segments be released.
    """

    def __init__(self, items: List[Tuple[bytes, Entry]], segments: List[Segment]):
        self._items = items
        self._segments = segments
        self._closed = False

    def __len__(self) -> int:
        return len(self._items)

    def keys(self) -> List[bytes]:
        return [k for k, _ in self._items]

    def __iter__(self) -> Iterator[Tuple[bytes, bytes]]:
        for key, entry in self._items:
            if self._closed:
                raise ClosedError("snapshot is closed")
            yield key, MiniKV._read_entry(key, entry)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            for seg in self._segments:
                seg.release()
            self._segments = []

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def __del__(self) -> None:  # best effort; explicit close() is preferred
        try:
            self.close()
        except Exception:
            pass


class _Worker:
    """A daemon thread that calls ``fn`` every ``interval`` seconds until stopped."""

    def __init__(self, name: str, interval: float, fn: Callable[[], None]):
        self._stop = threading.Event()
        self._fn = fn
        self._interval = interval
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            try:
                self._fn()
            except ClosedError:
                return
            except Exception:  # keep the worker alive; surface in logs
                log.exception("background task failed")

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not threading.current_thread():
            self._thread.join()


class MiniKV:
    """The storage engine. Thread-safe: many readers, one writer at a time."""

    def __init__(self, directory: str, options: Optional[Options] = None,
                 clock_ms: Optional[Callable[[], int]] = None):
        self.dir = os.path.abspath(directory)
        self.options = options or Options()
        self.options.validate()
        self._clock = clock_ms or (lambda: time.time_ns() // 1_000_000)

        self._lock = RWLock()                 # guards index, segments registry, active segment
        self._compact_lock = threading.Lock()  # one compaction at a time
        self._index: Dict[bytes, Entry] = {}
        self._ttl: Dict[bytes, Entry] = {}    # subset of index that has an expiry
        self._segments: Dict[int, Segment] = {}
        self._active: Optional[Segment] = None
        self._live_bytes = 0
        self._dirty = False
        self._closed = False
        self._close_lock = threading.Lock()
        self._workers: List[_Worker] = []
        self._lock_fd: Optional[int] = None
        self._pending_obsolete: set = set()   # segment ids whose files a committed compaction wants gone
        self._counters = {"puts": 0, "gets": 0, "deletes": 0, "compactions": 0,
                          "expired_removed": 0, "reclaimed_bytes": 0}
        self.recovery_report = RecoveryReport()

        os.makedirs(self.dir, exist_ok=True)
        self._acquire_dir_lock()
        try:
            self._recover()
        except BaseException:
            self._release_everything()
            raise
        self._start_workers()

    # ------------------------------------------------------------------ helpers
    def _now(self) -> int:
        return self._clock()

    def _path(self, name: str) -> str:
        return os.path.join(self.dir, name)

    def _check_open(self) -> None:
        if self._closed:
            raise ClosedError("store is closed")

    def _acquire_dir_lock(self) -> None:
        """Exclusive advisory lock on <dir>/LOCK: flock on POSIX, msvcrt.locking on Windows."""
        if fcntl is None and msvcrt is None:  # pragma: no cover
            return
        fd = os.open(self._path(LOCKFILE), os.O_RDWR | os.O_CREAT | _O_BINARY, 0o644)
        try:
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            else:  # pragma: no cover - Windows
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        except OSError:
            os.close(fd)
            raise StoreLockedError(f"{self.dir} is already open") from None
        self._lock_fd = fd

    def _index_set(self, key: bytes, entry: Entry) -> None:
        old = self._index.get(key)
        if old is not None:
            self._live_bytes -= old[_LEN]
        self._live_bytes += entry[_LEN]
        self._index[key] = entry
        if entry[_EXP]:
            self._ttl[key] = entry
        elif old is not None and old[_EXP]:
            self._ttl.pop(key, None)

    def _index_remove(self, key: bytes) -> Optional[Entry]:
        old = self._index.pop(key, None)
        if old is not None:
            self._live_bytes -= old[_LEN]
            if old[_EXP]:
                self._ttl.pop(key, None)
        return old

    # ------------------------------------------------------------------ recovery
    def _recover(self) -> None:
        t0 = time.perf_counter()
        report = self.recovery_report
        self._finish_interrupted_merge(report)

        ids = sorted(int(n[:-5]) for n in os.listdir(self.dir)
                     if n.endswith(".data") and n[:-5].isdigit())
        # drop empty segments (e.g. an active segment nothing was written to)
        live_ids = []
        for seg_id in ids:
            if os.path.getsize(self._path(data_name(seg_id))) == 0:
                os.unlink(self._path(data_name(seg_id)))
                try:
                    os.unlink(self._path(hint_name(seg_id)))
                except FileNotFoundError:
                    pass
            else:
                live_ids.append(seg_id)

        now = self._now()
        last_id = live_ids[-1] if live_ids else 0
        for seg_id in live_ids:
            self._recover_segment(seg_id, seg_id == last_id, now, report)

        next_id = last_id + 1
        self._active = self._create_active(next_id)
        report.segments = len(self._segments)
        report.duration_s = time.perf_counter() - t0
        log.info("recovered %d keys from %d segments in %.3fs (hints=%d scanned=%d truncated=%dB)",
                 len(self._index), report.segments, report.duration_s, report.hints_used,
                 report.segments_scanned, report.truncated_bytes)

    def _recover_segment(self, seg_id: int, is_last: bool, now: int, report: RecoveryReport) -> None:
        data_path = self._path(data_name(seg_id))
        hint_path = self._path(hint_name(seg_id))
        size = os.path.getsize(data_path)

        entries = None
        if self.options.use_hint_files:
            entries = read_hint(hint_path, size)
        if entries is not None:
            report.hints_used += 1
        else:
            report.segments_scanned += 1
            result = scan_segment(data_path)
            entries = result.entries
            if not result.clean:
                lost = result.size - result.valid_end
                if is_last:
                    # A crash can only tear the most recently written segment: cut the tail.
                    msg = (f"segment {seg_id}: {result.error}; truncating {lost} trailing bytes "
                           f"at offset {result.valid_end}")
                    log.warning(msg)
                    report.warnings.append(msg)
                    report.truncated_bytes += lost
                    fd = os.open(data_path, os.O_WRONLY | _O_BINARY)
                    try:
                        os.ftruncate(fd, result.valid_end)
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                    size = result.valid_end
                elif self.options.recovery_mode is RecoveryMode.STRICT:
                    raise CorruptionError(
                        f"segment {seg_id} is corrupt at offset {result.valid_end} ({result.error}); "
                        f"open with RecoveryMode.SALVAGE to keep the readable prefix")
                else:
                    msg = (f"segment {seg_id}: {result.error} at offset {result.valid_end}; "
                           f"{lost} bytes unreadable (salvage mode)")
                    log.error(msg)
                    report.warnings.append(msg)
                    # leave the file untouched: do not destroy evidence
            if size == 0:  # whole segment was garbage
                os.unlink(data_path)
                try:
                    os.unlink(hint_path)
                except FileNotFoundError:
                    pass
                return
            if self.options.use_hint_files and size == result.valid_end:
                write_hint(hint_path, entries, size)

        seg = Segment(seg_id, data_path, writable=False)
        self._segments[seg_id] = seg
        for key, off, length, expire, flags in entries:
            report.records += 1
            if flags & FLAG_TOMBSTONE:
                self._index_remove(key)
            elif expire and expire <= now:
                report.expired_dropped += 1
                self._index_remove(key)  # an expired version must still shadow older ones
            else:
                self._index_set(key, (seg, off, length, expire))

    def _finish_interrupted_merge(self, report: RecoveryReport) -> None:
        manifest_path = self._path(MANIFEST)
        if os.path.exists(manifest_path):
            with open(manifest_path, "r", encoding="utf-8") as f:
                manifest = json.load(f)
            self._install_outputs(manifest)
            self._delete_obsolete(manifest["obsolete"])
            self._remove_manifest()
            report.finished_interrupted_merge = True
            report.warnings.append("completed an interrupted compaction")
        # Anything else that is a temp artefact never reached its commit point.
        for name in os.listdir(self.dir):
            if name.endswith(".tmp") or name.endswith(".merge"):
                os.unlink(self._path(name))

    def _install_outputs(self, manifest: dict) -> None:
        """Rename compaction outputs (*.merge) to their final names. Idempotent.

        Output segments always get brand-new ids, so this never replaces an existing file -
        important on Windows, where a file that is still open cannot be replaced or deleted.
        """
        for seg_id in manifest["outputs"]:
            for name in (data_name(seg_id), hint_name(seg_id)):
                tmp = self._path(name + ".merge")
                if os.path.exists(tmp):
                    os.replace(tmp, self._path(name))
        _fsync_dir(self.dir)

    def _delete_obsolete(self, ids) -> set:
        """Try to delete the files of obsolete segments. Returns ids that still have files
        (e.g. Windows refuses to delete a file a reader still has open)."""
        remaining = set()
        for seg_id in ids:
            for name in (data_name(seg_id), hint_name(seg_id)):
                path = self._path(name)
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass
                except OSError:
                    remaining.add(seg_id)
        _fsync_dir(self.dir)
        return remaining

    def _remove_manifest(self) -> None:
        try:
            os.unlink(self._path(MANIFEST))
        except FileNotFoundError:
            pass
        _fsync_dir(self.dir)

    def _settle_manifest(self) -> None:
        """Delete whatever obsolete files can be deleted now; drop the manifest once none remain.
        While any obsolete file survives, the manifest stays so recovery can finish the job."""
        if not self._pending_obsolete and not os.path.exists(self._path(MANIFEST)):
            return
        self._pending_obsolete = self._delete_obsolete(self._pending_obsolete)
        if not self._pending_obsolete:
            self._remove_manifest()

    def _create_active(self, seg_id: int) -> Segment:
        seg = Segment(seg_id, self._path(data_name(seg_id)), writable=True)
        self._segments[seg_id] = seg
        _fsync_dir(self.dir)
        return seg

    # ------------------------------------------------------------------ workers
    def _start_workers(self) -> None:
        o = self.options
        if o.fsync_policy is FsyncPolicy.INTERVAL:
            self._workers.append(_Worker("minikv-fsync", o.fsync_interval_ms / 1000.0, self._sync_if_dirty))
        if o.ttl_sweep_interval_s > 0:
            self._workers.append(_Worker("minikv-ttl", o.ttl_sweep_interval_s, self.sweep_expired))
        if o.auto_compact_interval_s > 0:
            self._workers.append(_Worker("minikv-compact", o.auto_compact_interval_s, self._maybe_auto_compact))

    def _sync_if_dirty(self) -> None:
        if not self._dirty:
            return
        with self._lock.read():
            if self._closed or self._active is None:
                return
            seg = self._active
            self._dirty = False
            acquired = seg.acquire()
        if acquired:
            try:
                seg.sync()
            finally:
                seg.release()

    def _maybe_auto_compact(self) -> None:
        o = self.options
        with self._lock.read():
            if self._closed:
                return
            disk = sum(s.size for s in self._segments.values())
            ratio = 1.0 - (self._live_bytes / disk) if disk else 0.0
        if disk >= o.auto_compact_min_bytes and ratio >= o.auto_compact_garbage_ratio:
            if self._compact_lock.acquire(blocking=False):
                try:
                    self._compact_locked()
                finally:
                    self._compact_lock.release()

    # ------------------------------------------------------------------ write path
    def _rotate_locked(self, next_id: Optional[int] = None) -> None:
        """Seal the active segment and open a fresh one. Caller holds the write lock.
        An empty active segment is discarded instead of sealed."""
        old = self._active
        assert old is not None
        if old.size > 0:
            old.sync()  # sealed segments are always durable
            if self.options.use_hint_files and old.hint_entries is not None:
                write_hint(self._path(hint_name(old.id)), old.hint_entries, old.size)
            old.hint_entries = None
            old.writable = False
        else:
            self._segments.pop(old.id, None)
            old.retire(delete_data=True, delete_hint=self._path(hint_name(old.id)))
        self._active = self._create_active(next_id if next_id is not None else old.id + 1)

    def _room_for(self, nbytes: int) -> Segment:
        active = self._active
        assert active is not None
        if active.size > 0 and active.size + nbytes > self.options.max_segment_bytes:
            self._rotate_locked()
            active = self._active
        return active

    def _after_append(self, seg: Segment) -> None:
        policy = self.options.fsync_policy
        if policy is FsyncPolicy.ALWAYS:
            seg.sync()
        elif policy is FsyncPolicy.INTERVAL:
            self._dirty = True

    def put(self, key: KeyLike, value: ValueLike, ttl: Optional[float] = None) -> None:
        """Store ``value`` under ``key``. ``ttl`` is a lifetime in seconds (None = forever)."""
        k = _to_bytes(key, "key")
        v = _to_bytes(value, "value")
        self._validate(k, v)
        now = self._now()
        expire = self._expire_at(now, ttl)
        rec = encode_record(k, v, now, expire)
        with self._lock.write():
            self._check_open()
            seg = self._room_for(len(rec))
            off = seg.append(rec)
            seg.hint_entries.append((k, off, len(rec), expire, 0))
            self._index_set(k, (seg, off, len(rec), expire))
            self._after_append(seg)
            self._counters["puts"] += 1

    def delete(self, key: KeyLike) -> bool:
        """Delete ``key``. Returns True if it existed (and a tombstone was written)."""
        k = _to_bytes(key, "key")
        self._validate(k, b"")
        now = self._now()
        rec = encode_record(k, b"", now, 0, FLAG_TOMBSTONE)
        with self._lock.write():
            self._check_open()
            entry = self._index.get(k)
            if entry is None or (entry[_EXP] and entry[_EXP] <= now):
                if entry is not None:
                    self._index_remove(k)
                return False
            seg = self._room_for(len(rec))
            off = seg.append(rec)
            seg.hint_entries.append((k, off, len(rec), 0, FLAG_TOMBSTONE))
            self._index_remove(k)
            self._after_append(seg)
            self._counters["deletes"] += 1
            return True

    def batch(self) -> WriteBatch:
        """``with db.batch() as b: b.put(...); b.delete(...)`` - applied atomically on exit."""
        return WriteBatch(self)

    def write(self, batch: WriteBatch) -> None:
        """Apply all operations in ``batch`` atomically (all visible and durable, or none)."""
        if not batch.ops:
            return
        now = self._now()
        inner: List[bytes] = []
        meta: List[Tuple[bytes, int, int, int, int]] = []  # key, rel_off, length, expire, flags
        rel = 0
        for k, v, ttl in batch.ops:
            self._validate(k, v or b"")
            if v is None:
                rec = encode_record(k, b"", now, 0, FLAG_TOMBSTONE)
                meta.append((k, rel, len(rec), 0, FLAG_TOMBSTONE))
            else:
                expire = self._expire_at(now, ttl)
                rec = encode_record(k, v, now, expire)
                meta.append((k, rel, len(rec), expire, 0))
            inner.append(rec)
            rel += len(rec)
        if rel > MAX_BATCH_SIZE:
            raise ValueError("batch too large")
        container = encode_batch(inner, now)
        with self._lock.write():
            self._check_open()
            seg = self._room_for(len(container))
            base = seg.append(container) + HEADER_SIZE  # container key is empty
            for k, rel_off, length, expire, flags in meta:
                off = base + rel_off
                seg.hint_entries.append((k, off, length, expire, flags))
                if flags & FLAG_TOMBSTONE:
                    self._index_remove(k)
                else:
                    self._index_set(k, (seg, off, length, expire))
            self._after_append(seg)
            self._counters["puts"] += sum(1 for m in meta if not m[4] & FLAG_TOMBSTONE)
            self._counters["deletes"] += sum(1 for m in meta if m[4] & FLAG_TOMBSTONE)

    @staticmethod
    def _validate(key: bytes, value: bytes) -> None:
        if not key:
            raise ValueError("key must not be empty")
        if len(key) > MAX_KEY_SIZE:
            raise ValueError(f"key too large (max {MAX_KEY_SIZE} bytes)")
        if len(value) > MAX_VALUE_SIZE:
            raise ValueError(f"value too large (max {MAX_VALUE_SIZE} bytes)")

    @staticmethod
    def _expire_at(now_ms: int, ttl: Optional[float]) -> int:
        if ttl is None:
            return 0
        if ttl <= 0:
            raise ValueError("ttl must be positive")
        return now_ms + max(1, int(ttl * 1000))

    # ------------------------------------------------------------------ read path
    @staticmethod
    def _read_entry(key: bytes, entry: Entry) -> bytes:
        seg, off, length, _exp = entry
        raw = seg.read_at(off, length)
        try:
            rec, n = decode_record(raw)
        except CorruptionError as exc:
            raise CorruptionError(f"{exc} (key={key!r}, segment={seg.id}, offset={off})") from None
        if n != length or rec.key != key or rec.is_tombstone:
            raise CorruptionError(f"record does not match index (key={key!r}, segment={seg.id}, offset={off})")
        return rec.value

    def get(self, key: KeyLike, default: Optional[bytes] = None) -> Optional[bytes]:
        """Return the value for ``key`` or ``default``. Raises CorruptionError on a bad CRC."""
        k = _to_bytes(key, "key")
        now = self._now()
        with self._lock.read():
            self._check_open()
            entry = self._index.get(k)
            if entry is None:
                self._counters["gets"] += 1
                return default
            expired = bool(entry[_EXP]) and entry[_EXP] <= now
            seg = entry[_SEG]
            if not expired and not seg.acquire():  # cannot happen while open; be defensive
                raise ClosedError("segment closed")
        self._counters["gets"] += 1
        if expired:
            self._expire_lazily(k, entry)
            return default
        try:
            return self._read_entry(k, entry)
        finally:
            seg.release()

    def _expire_lazily(self, key: bytes, entry: Entry) -> None:
        with self._lock.write():
            if not self._closed and self._index.get(key) is entry:
                self._index_remove(key)
                self._counters["expired_removed"] += 1

    def contains_key(self, key: KeyLike) -> bool:
        k = _to_bytes(key, "key")
        now = self._now()
        with self._lock.read():
            self._check_open()
            entry = self._index.get(k)
            return entry is not None and not (entry[_EXP] and entry[_EXP] <= now)

    __contains__ = contains_key

    def ttl_ms(self, key: KeyLike) -> Optional[int]:
        """Remaining lifetime in ms; -1 if the key has no TTL; None if it does not exist."""
        k = _to_bytes(key, "key")
        now = self._now()
        with self._lock.read():
            self._check_open()
            entry = self._index.get(k)
            if entry is None:
                return None
            if not entry[_EXP]:
                return -1
            remaining = entry[_EXP] - now
            return remaining if remaining > 0 else None

    def __len__(self) -> int:
        with self._lock.read():
            return len(self._index)

    def snapshot(self, prefix: KeyLike = b"", limit: Optional[int] = None) -> Snapshot:
        """Consistent point-in-time view, sorted by key, optionally restricted to a prefix."""
        p = _to_bytes(prefix, "prefix")
        now = self._now()
        with self._lock.read():
            self._check_open()
            items = [(k, e) for k, e in self._index.items()
                     if (not p or k.startswith(p)) and not (e[_EXP] and e[_EXP] <= now)]
            items.sort(key=lambda kv: kv[0])
            if limit is not None:
                items = items[:limit]
            segs = list({id(e[_SEG]): e[_SEG] for _, e in items}.values())
            for s in segs:
                s.acquire()
        return Snapshot(items, segs)

    def scan(self, prefix: KeyLike = b"", limit: Optional[int] = None) -> List[Tuple[bytes, bytes]]:
        """All (key, value) pairs whose key starts with ``prefix``, sorted by key."""
        with self.snapshot(prefix, limit) as snap:
            return list(snap)

    def keys(self, prefix: KeyLike = b"") -> List[bytes]:
        with self.snapshot(prefix) as snap:
            return snap.keys()

    # ------------------------------------------------------------------ TTL sweep
    def sweep_expired(self) -> int:
        """Remove expired keys from the index. Returns how many were removed."""
        now = self._now()
        with self._lock.read():
            if self._closed:
                raise ClosedError("store is closed")
            expired = [(k, e) for k, e in self._ttl.items() if e[_EXP] <= now]
        if not expired:
            return 0
        removed = 0
        with self._lock.write():
            if self._closed:
                raise ClosedError("store is closed")
            for k, e in expired:
                if self._index.get(k) is e:
                    self._index_remove(k)
                    removed += 1
            self._counters["expired_removed"] += removed
        return removed

    # ------------------------------------------------------------------ compaction
    def compact(self) -> Optional[CompactionResult]:
        """Merge sealed segments, dropping overwritten, deleted and expired records.

        Reads keep working throughout; writers are blocked only for brief index-swap
        steps. Returns None if there was nothing to do.
        """
        with self._compact_lock:
            return self._compact_locked()

    def _compact_locked(self) -> Optional[CompactionResult]:
        t0 = time.perf_counter()
        self._settle_manifest()  # finish any earlier compaction whose obsolete files were still pinned

        # 1. Seal the active segment so every existing record lives in an immutable file, and
        #    jump the new active segment's id ahead, leaving a block of free ids for the outputs.
        #    Outputs therefore get NEW ids (never replacing an open file) that still sort after
        #    everything they replace and before everything written from now on.
        with self._lock.write():
            self._check_open()
            old_active = self._active
            merge_segs = sorted((s for s in self._segments.values()
                                 if s is not old_active or old_active.size > 0), key=lambda s: s.id)
            if not merge_segs:
                return None
            base_id = old_active.id
            self._rotate_locked(next_id=base_id + len(merge_segs) + 1)
            bytes_before = sum(s.size for s in merge_segs)
        merge_set = {id(s) for s in merge_segs}

        # 2. snapshot the entries that point into the merge set (readers/writers continue)
        now = self._now()
        with self._lock.read():
            self._check_open()
            items = [(k, e) for k, e in self._index.items() if id(e[_SEG]) in merge_set]
        items.sort(key=lambda kv: (kv[1][_SEG].id, kv[1][_OFF]))  # sequential I/O

        # 3. copy live records into *.merge files (no locks held)
        max_outputs = len(merge_segs)
        outputs: List[dict] = []
        pending: List[Tuple[bytes, Entry, Optional[int], int]] = []
        max_seg = self.options.max_segment_bytes
        cur: Optional[dict] = None
        try:
            for key, old in items:
                seg, off, length, expire = old
                if expire and expire <= now:
                    pending.append((key, old, None, 0))  # expired: drop from index at swap
                    continue
                raw = seg.read_at(off, length)
                if len(raw) != length or zlib.crc32(raw[4:]) & 0xFFFFFFFF != int.from_bytes(raw[:4], "big"):
                    raise CorruptionError(
                        f"compaction aborted: corrupt record for key={key!r} in segment {seg.id}")
                if cur is None or (cur["size"] >= max_seg and len(outputs) < max_outputs):
                    if cur is not None:
                        cur["file"].flush()
                    out_id = base_id + 1 + len(outputs)
                    path = self._path(data_name(out_id) + ".merge")
                    cur = {"id": out_id, "size": 0, "hint": [], "path": path,
                           "file": open(path, "wb", buffering=1 << 20)}
                    outputs.append(cur)
                new_off = cur["size"]
                cur["file"].write(raw)
                cur["size"] += length
                cur["hint"].append((key, new_off, length, expire, 0))
                pending.append((key, old, len(outputs) - 1, new_off))

            for out in outputs:
                f = out["file"]
                f.flush()
                os.fsync(f.fileno())
                f.close()
                if self.options.use_hint_files:
                    write_hint(self._path(hint_name(out["id"]) + ".merge"), out["hint"], out["size"])
        except BaseException:
            for out in outputs:
                try:
                    out["file"].close()
                except Exception:
                    pass
            for name in os.listdir(self.dir):
                if name.endswith(".merge") or name.endswith(".tmp"):
                    try:
                        os.unlink(self._path(name))
                    except OSError:
                        pass
            raise

        # 4. COMMIT POINT: the manifest. Before it nothing happened (leftover .merge files are
        #    discarded at open); after it recovery completes the job. It also lists obsolete ids
        #    from earlier compactions whose files could not be deleted yet.
        out_ids = [o["id"] for o in outputs]
        obsolete = sorted(self._pending_obsolete | {s.id for s in merge_segs})
        manifest = {"outputs": out_ids, "obsolete": obsolete}
        tmp = self._path(MANIFEST + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(manifest, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._path(MANIFEST))
        _fsync_dir(self.dir)
        self._pending_obsolete = set(obsolete)
        self._install_outputs(manifest)

        # 5. open the new files, then swap index entries in small write-locked chunks
        new_segs = [Segment(o["id"], self._path(data_name(o["id"])), writable=False) for o in outputs]
        CHUNK = 5000
        for i in range(0, len(pending), CHUNK):
            with self._lock.write():
                if self._closed:
                    break
                for key, old, out_idx, new_off in pending[i:i + CHUNK]:
                    if self._index.get(key) is not old:
                        continue  # overwritten/deleted since the snapshot: leave it alone
                    if out_idx is None:
                        self._index_remove(key)
                        self._counters["expired_removed"] += 1
                    else:
                        self._index_set(key, (new_segs[out_idx], new_off, old[_LEN], old[_EXP]))
        with self._lock.write():
            for s in merge_segs:
                if self._segments.get(s.id) is s:
                    del self._segments[s.id]
            for s in new_segs:
                self._segments[s.id] = s
            bytes_after = sum(s.size for s in new_segs)
            live_keys = len(self._index)
            self._counters["compactions"] += 1
            self._counters["reclaimed_bytes"] += bytes_before - bytes_after

        # 6. retire the old segments: each closes (and deletes its files) when its last reader
        #    leaves. Then delete whatever is already deletable and drop the manifest if done.
        for s in merge_segs:
            s.retire(delete_data=True, delete_hint=self._path(hint_name(s.id)))
        self._settle_manifest()

        result = CompactionResult(len(merge_segs), len(new_segs), bytes_before, bytes_after,
                                  live_keys, time.perf_counter() - t0)
        log.info("compaction: %d -> %d segments, %d -> %d bytes in %.3fs", result.segments_before,
                 result.segments_after, bytes_before, bytes_after, result.duration_s)
        return result

    # ------------------------------------------------------------------ misc
    def sync(self) -> None:
        """Force an fsync of the active segment now."""
        with self._lock.write():
            self._check_open()
            self._active.sync()
            self._dirty = False

    def verify(self) -> List[str]:
        """Re-read and CRC-check every live record. Returns a list of problems (empty = healthy)."""
        problems: List[str] = []
        with self.snapshot() as snap:
            for key, entry in snap._items:
                try:
                    MiniKV._read_entry(key, entry)
                except CorruptionError as exc:
                    problems.append(str(exc))
        return problems

    def stats(self) -> Dict[str, object]:
        with self._lock.read():
            self._check_open()
            disk = sum(s.size for s in self._segments.values())
            return {
                "keys": len(self._index),
                "keys_with_ttl": len(self._ttl),
                "segments": len(self._segments),
                "active_segment": self._active.id,
                "disk_bytes": disk,
                "live_bytes": self._live_bytes,
                "garbage_ratio": round(1.0 - self._live_bytes / disk, 4) if disk else 0.0,
                "fsync_policy": self.options.fsync_policy.value,
                **self._counters,
                "recovery_ms": round(self.recovery_report.duration_s * 1000, 2),
                "recovery_hints_used": self.recovery_report.hints_used,
                "recovery_segments_scanned": self.recovery_report.segments_scanned,
                "recovery_truncated_bytes": self.recovery_report.truncated_bytes,
            }

    # ------------------------------------------------------------------ shutdown
    def close(self) -> None:
        """Flush, seal the active segment (writing its hint file) and release the directory."""
        with self._close_lock:
            if self._closed:
                return
            for w in self._workers:
                w.stop()
            self._workers = []
            with self._compact_lock:
                with self._lock.write():
                    self._closed = True
                    active = self._active
                    if active is not None:
                        if active.size == 0:
                            active.retire(delete_data=True)
                            self._segments.pop(active.id, None)
                        else:
                            active.sync()
                            if self.options.use_hint_files and active.hint_entries is not None:
                                write_hint(self._path(hint_name(active.id)), active.hint_entries, active.size)
                    self._release_everything(settle=True)

    def _release_everything(self, settle: bool = False) -> None:
        for seg in list(self._segments.values()):
            seg.close()
        self._segments.clear()
        if settle:  # all our descriptors are closed now, so leftover obsolete files can go
            try:
                self._settle_manifest()
            except OSError:
                pass
        if self._lock_fd is not None:
            try:
                if fcntl is not None:
                    fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
                elif msvcrt is not None:  # pragma: no cover - Windows
                    os.lseek(self._lock_fd, 0, os.SEEK_SET)
                    msvcrt.locking(self._lock_fd, msvcrt.LK_UNLCK, 1)
            except OSError:
                pass
            finally:
                os.close(self._lock_fd)
                self._lock_fd = None

    def _simulate_crash(self) -> None:
        """TEST HOOK: drop the store as if the process died - no seal, no hint, no final fsync."""
        for w in self._workers:
            w.stop()
        self._workers = []
        with self._compact_lock:
            with self._lock.write():
                self._closed = True
                self._release_everything()

    def __enter__(self) -> "MiniKV":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
