# MiniKV design notes

Written so you can explain every decision in an interview: *what* was chosen, *why*, *what it costs*, and
*what you would say if challenged*.

## 1. The one-sentence pitch

"MiniKV is a Bitcask: all writes are sequential appends to a log, a hash table in RAM points at the newest
version of every key, so a read is one hash lookup and one disk read, and a background compactor reclaims
the space taken by old versions."

## 2. Why a log-structured hash store (Bitcask) at all?

| Need | Consequence |
|---|---|
| Simple to prove correct | One append-only write path; immutable files; no in-place updates, no page splits, no tree rebalancing. |
| Fast writes | Sequential I/O only. |
| Fast point reads | In-memory index -> exactly one `pread`. |
| Crash safety | The only "torn" state possible is a partial record at the end of the newest file; CRCs find it. |

The price is that **the key set must fit in RAM** and **ordered scans are not efficient**. I accept both and
document them (README, "What MiniKV does NOT do"). *If challenged:* "An LSM tree removes the RAM limit but
adds write amplification, bloom filters, level management and a much larger test surface. For a store whose keys
fit in memory, Bitcask is the simpler, faster-to-read design."

## 3. Record format

`crc32 | timestamp | expire_at | flags | key_len | val_len | key | value` (29-byte header, big-endian).

* **CRC first, covering everything after it.** Recovery needs one decision per record: "is this whole record
  intact?". Covering header *and* body means a flipped length byte is caught too (otherwise a corrupted length
  could send the scanner to a bogus offset).
* **Sanity-bound the lengths before trusting them.** Garbage that happens to look like a header with a 3 GB length
  is rejected on size alone, without trying to read 3 GB. (Key <= 64 KiB, value <= 1 GiB.)
* **Absolute `expire_at` in the record.** A TTL has to survive restarts and compaction; storing a deadline (not a
  duration) means a record is self-describing and the clock is the only input. `0` = no TTL.
* **Tombstone as a flag, not a magic value.** A tombstone is a normal record with `flags & 1`; there is no value
  that a user could store that collides with it.
* **Explicit `flags` byte** gives room for evolution; the scanner rejects unknown bits rather than guessing.
* **Big-endian** is just a convention (network order) - hexdumps read naturally.

### Atomic batches

Requirement: a multi-key write must be all-or-nothing across a crash. Options considered:

1. Begin/commit marker records - needs recovery to buffer records until it sees a commit and handle "begin without commit". More states.
2. A write-ahead log separate from the data - doubles the write path.
3. **One container record** whose value is several ordinary records. *(chosen)*

Because a single CRC covers the container, the atomicity guarantee is just the record-validity guarantee we already
have: a torn container fails its CRC and is truncated away with the rest of the tail. Inner records are normal,
independently valid records, so index entries can point *directly* at them and reads/compaction need no special case.
Cost: a batch must be materialized in memory before writing (bounded by `MAX_BATCH_SIZE`).

## 4. Segments and rotation

Files are `NNNNNNNN.data`; exactly one (the highest id) is *active*. At `max_segment_bytes` it is sealed - fsynced,
its hint file written - and a new one starts.

* **Why segments instead of one file?** Compaction can only drop garbage from files that are no longer being written,
  and an old file can be deleted in one `unlink`.
* **Why fsync at seal time even with `fsync=OS`?** This is the keystone of the recovery rule: *only the newest segment
  can be torn*. Sealed segments are durable, so corruption in one of them is real damage (bit rot, bad disk), not a crash
  artefact, and is treated as an error rather than silently repaired.
* **A record is never split across segments**; a record bigger than the limit gets a segment to itself.
* **A fresh active segment on every open** (instead of appending to the old tail). Every pre-existing segment is then
  immutable and hint-able, and nothing ever appends after a recovery truncation. Cost: many open/close cycles create
  small segments; compaction merges them.

## 5. The in-memory index

`dict[bytes, (segment_obj, offset, length, expire_ms)]`.

* Entries reference the **Segment object**, not an integer id. This is what makes compaction's index swap simple:
  an entry is valid as long as its Segment object is alive, and the same numeric id can be reused by a merged
  segment without any ambiguity.
* The index stores *length* so a read is a single `pread` of exactly the record (no header-then-body round trips).
* Separate `ttl` dict containing only keys with an expiry, so the sweeper is O(keys with TTL), not O(all keys).
* A `live_bytes` counter makes `garbage_ratio = 1 - live/disk` free to compute - used by stats and auto-compaction.

## 6. Durability: the fsync policy

| Policy | Guarantee when `put` returns | Use |
|---|---|---|
| `ALWAYS` | Data is on stable storage (fsync done) | Must-not-lose data; slowest (one fsync per write/batch, inside the write lock) |
| `INTERVAL` (default, 100 ms) | Survives a *process* crash; may lose up to ~interval on power loss | Typical |
| `OS` | Survives a process crash; power-loss window is the kernel's writeback delay | Bulk loads, caches |

Notes worth saying out loud:

* "Process crash" and "power loss" are different. After `write()` returns, data is in the kernel page cache and survives
  `kill -9`; only power loss/kernel panic needs `fsync`. My SIGKILL test therefore verifies *process* crashes; I say
  so in the README rather than overclaiming.
* New files and renames also require **fsyncing the directory** or the directory entry itself may be lost; I do it on
  segment creation and at compaction's commit steps.
* Honest limitation: with `ALWAYS`, concurrent writers serialize on the lock, each paying a full fsync. **Group commit**
  would batch them; it is listed under future work.

## 7. Crash recovery

Algorithm in README. The design points:

1. **Validate, don't trust.** Every record is CRC-checked while scanning.
2. **Truncate only the tail of the newest segment.** If that segment ends in garbage/partial record, `ftruncate` to the
   last valid byte (and fsync). Everything before is intact by construction (we append only).
3. **Do not "resync" after corruption.** Once a record's length is untrustworthy there is no safe way to find the next
   record boundary in a headerless log. Hence: stop at the first bad record.
4. **Sealed-segment corruption is an error by default** (`STRICT`). Silently discarding the remainder of an old segment is
   data loss with no signal. `SALVAGE` exists for operators who prefer a partial store, and it leaves the damaged file
   untouched (no destroying evidence) and reports a warning.
5. **Expired and tombstoned records *remove* the key during replay** rather than being skipped. Skipping would let an
   older, still-valid version resurrect: `put k=old`, `put k=new ttl=1s` (expires) - on restart, skipping the expired
   record would bring back `old`. A dedicated test covers this.
6. **Idempotent and repeatable.** Recovery can crash and be rerun any number of times and reach the same state.

### Hint files

A hint is the key directory of one sealed segment (`key, offset, length, expire, flags`), so startup avoids reading
and CRC-checking all the values (the dominant cost). Safety rules:

* Written atomically (tmp + fsync + rename); has its own CRC; records the **data file size** it describes.
* Any mismatch (missing, bad CRC, wrong size, wrong magic) => silently fall back to scanning. A hint is an optimisation,
  never a source of truth.
* **Trade-off, stated plainly:** trusting a hint skips value verification at startup. Corruption in a value is still
  caught on every read (CRC) and by `verify()`. If you want startup verification, set `use_hint_files=False`.
* Stale-hint hazard avoided by construction: compaction outputs and their hints get brand-new names, so an old hint can never
  sit next to different data of the same size.

## 8. Compaction

Goal: drop overwritten, deleted and expired records without stopping reads and without ever exposing a half-merged state.

**What gets merged:** all sealed segments, after sealing the active one. Merging a *prefix of history* (everything older
than the active segment) is what makes it safe to drop tombstones: no older version of a deleted key can exist outside
the merge set to be resurrected.

**Liveness comes from the index**, not from rescanning files: an entry is live iff the index still points at it. That's
simpler and faster than re-deriving it, and naturally excludes deleted and expired keys.

**Phases** (README has the diagram):

1. Seal active (short write lock). Snapshot index entries pointing into the merge set (short read lock).
2. Copy live records, sorted by (segment, offset) for sequential reads, into `*.merge` files - **no locks held**. Each raw
   record is CRC-checked while copying; a corrupt one **aborts** compaction (we refuse to launder corruption into a new file).
3. **Commit point = `MERGE_MANIFEST`** (written tmp+fsync+rename). Before it: nothing happened (leftover `.merge` files
   are deleted at startup). After it: recovery *completes* the swap. Never a state where it is ambiguous.
4. Rename each `.merge` file to its **final name**, then delete the obsolete segments. Both steps are idempotent so recovery
   can redo them. If an obsolete file cannot be deleted yet (Windows: a reader still has it open) the manifest stays and
   lists it; the file is deleted when its last reader leaves, and the manifest is dropped by the next compaction or `close()`.
   Later manifests carry forward any still-pending obsolete ids, so a pending deletion is never forgotten.
5. Swap index entries in **chunks of 5,000 under short write locks**, using compare-and-set: only if the entry is still the
   exact object snapshotted (`is`). A key written or deleted since the snapshot keeps its newer state.
6. Retire old Segment objects: the file descriptor closes only when the last reader/snapshot releases it.

**How are output ids chosen?** Replay order must equal write order, and an output must sort after what it replaces and
before everything written later. At the start of compaction the active segment is sealed and the *new* active segment gets
`base + N + 1`, where `base` is the highest existing id and `N` the number of segments being merged; outputs take
`base+1 ... base+N`. They are brand-new names, so compaction never replaces an existing file (the first version reused the
old ids and renamed over them, which works on POSIX but is impossible on Windows while a reader has the file open, and also
needed special care for stale hint files). Ids are just an ordering, so gaps are harmless.

**Why is it safe for readers?** Readers pin the segment (refcount) under the read lock before releasing it, and old segment
objects are only closed when the last pin is released. Index entries point at Segment *objects*, so a reader holding an
old entry keeps reading the old file (POSIX lets you unlink it meanwhile; on Windows deletion is simply deferred until
the descriptor closes).

**Why not block reads at all?** Index swap needs the write lock, but only in 5,000-entry slices; the expensive part
(I/O) holds no locks.

Cost: every compaction rewrites *all* live data (write amplification = live/total). Per-segment garbage statistics with
partial compaction is listed under future work.

## 9. Concurrency

* **Writer-preferring RW lock** (the stdlib has none): many readers or one writer; a waiting writer blocks new readers so a
  stream of reads cannot starve writes.
* Readers hold the lock only for the **index lookup**; the disk read happens after it is released, protected by the segment
  reference count rather than the lock. This keeps the lock hold time tiny and lets slow `pread`s overlap.
* One lock covers index + active segment + registry. A finer-grained (striped) design adds complexity for little gain here,
  given that the write path is a single append.
* Lock order is always `compact_lock -> RW lock`; the RW lock is not re-entrant and no code calls out while holding it except
  to file I/O it owns.
* Background threads: fsync (INTERVAL), TTL sweeper, optional auto-compaction. All daemon threads with stop events; `close()`
  joins them and waits for an in-flight compaction before sealing.
* A directory `flock` rejects a second opener (another process, or another `MiniKV` in the same process).

## 10. TTL

* Lazy: reads/`contains_key`/`scan` treat an expired entry as absent. Periodic sweep (default 1 s) removes them from the index.
* Expiry is *not* written to the log as a tombstone: the deadline is already in the record, so replay reaches the same
  conclusion (see recovery rule 5), and we avoid write traffic for something that is a pure function of time.
* Disk space of expired records is reclaimed only by compaction (expired records are not copied).
* Clock is injectable (`clock_ms`), which is how tests are deterministic.

## 11. The TCP server

* **Redis RESP2 subset** instead of a bespoke protocol: binary-safe, trivially parsable, and testable with `redis-cli`.
  Inline commands are also accepted so `nc` works.
* **Fixed `ThreadPoolExecutor`** per the requirements; each worker owns one connection until it closes or idles out
  (`idle_timeout_s`), so concurrent connections are bounded by the pool size. Protocol limits (line length, bulk size,
  arg count) defend against trivial memory exhaustion. An evented server is listed as future work.
* Errors never kill a worker thread: every command is wrapped; protocol errors reply `-ERR` and close.
* No auth/TLS: documented as localhost-only.

## 12. Python-specific decisions

| Typical approach | Here | Why / consequence |
|---|---|---|
| Build tool + third-party test framework | `pyproject.toml` + stdlib `unittest` + `Makefile` / `run_tests.py` | Zero dependencies; `python run_tests.py` works anywhere. |
| Dedicated benchmark framework | `benchmarks/bench.py` | No Python equivalent in the stdlib; it warms up, repeats runs on fresh dirs, reports median/min/max, and never fabricates a number. |
| Library read/write lock | Own `RWLock` | Python's standard library has none. |
| Real thread parallelism | GIL | Threads interleave safely and overlap during blocking syscalls (`pread`, `write`, `fsync`) but do not use multiple cores for Python code. Correctness is unaffected; throughput is single-core bound. |
| Positional I/O | `os.pread`, `mmap` for scans | `pread` is thread-safe positional I/O with no shared file offset; `mmap` makes the recovery scan fast and simple. |
| POSIX file semantics | Portable code paths for Windows | No `fcntl` -> `msvcrt.locking`; no `os.pread` -> lock-protected seek+read (the fd offset is shared with appends); no deleting/renaming open files -> fresh ids + deferred deletion + manifest kept while files are pinned. All three were exercised on Linux by forcing the portable I/O path and by an emulation (`tests/winsim.py`) of Windows' open-file rules over the whole suite; they have not been run on a real Windows machine. |
| Memory | Per-key overhead is larger | A `bytes` key + tuple per entry. The "index must fit in RAM" limit bites earlier than in a compiled implementation. |

## 13. Testing philosophy

* **Test the invariants, not the implementation:** after *any* of {clean close, crash, truncation at every byte offset,
  garbage tail, interrupted compaction, SIGKILL}, the store opens and equals the reference model (or a *prefix* of it where
  non-durable writes were legitimately lost).
* **Model-based testing**: thousands of random operations (puts, deletes, batches, scans, TTL clock jumps, compactions,
  clean restarts *and* simulated crashes) against a `dict` oracle, with fixed seeds so a failure is reproducible.
* **Concurrency test with an exact oracle:** threads own disjoint key ranges so each has a precise local model, while a
  compactor runs continuously - the final state must equal the union of the models, before and after a restart.
* **Failure injection** for compaction by replacing the output-install step to simulate dying at specific points.
* **Platform emulation:** the suite can be run with `MINIKV_FORCE_PORTABLE_IO=1` (no `pread`) and with
  `MINIKV_TEST_WINDOWS_SEMANTICS=1`, which makes `unlink`/`rename`/`replace` of an open file raise `PermissionError` the way
  Windows does. The first compaction design (rename merged files over the old ids) is exactly what this emulation rejects;
  the redesigned one passes the whole suite under it.
* A test hook (`_simulate_crash`) drops file descriptors without sealing or hinting - the closest in-process equivalent of a
  dead process.

## 14. Likely interview questions

* **What if the process dies mid-`write()`?** A partial record sits at the tail of the newest segment. Recovery finds it
  (bad length/CRC), truncates it. Nothing acknowledged under `fsync=ALWAYS` is lost.
* **Why not just `rename` the merged file over the old one and be done?** Many segments feed one merge. Replacing them needs
  a single commit point, otherwise a crash leaves a mix of old and new and deleted keys can resurrect. The manifest is that
  commit point and the redo steps are idempotent.
* **How do you avoid a reader seeing a deleted file?** Reference-counted segments; descriptors outlive the unlink.
* **What happens if a hint file lies?** It can't lie about size or integrity (size + CRC checked), but a bit flip in a *value*
  is caught later by the per-record CRC on read/`verify()`.
* **Why does `delete` of a missing key not write a tombstone?** There is nothing to shadow; writing it would only add
  garbage. (Inside a batch, deletes always write one - cheap and keeps the batch a faithful ordered log.)
* **What's the failure mode when the dataset outgrows RAM?** Memory exhaustion at open - the index is the whole key set.
  The remedy is a different engine (LSM/B-tree) or sharding.
* **Biggest weakness?** Write amplification of "merge everything" compaction and the lock-held fsync under `ALWAYS`; both are
  concrete, bounded, and have a described fix.
