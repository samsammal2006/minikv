# MiniKV

A persistent, crash-safe, **Bitcask-style** key-value database engine written in **pure Python**
(standard library only - no runtime or test dependencies). It ships as an embedded library, an
interactive CLI, and a small Redis-protocol TCP server with a Python client.

* Append-only, CRC-checked log segments with configurable rotation size
* In-memory hash index rebuilt on startup (from hint files, or by scanning)
* Crash recovery: validates checksums, truncates a torn tail record, rebuilds the index
* Configurable durability: fsync on **every write**, **every N ms**, or **OS-managed**
* Background compaction that atomically swaps segments while reads continue
* Per-key TTL (lazy expiry + periodic sweep), prefix scan, atomic batches, point-in-time snapshots
* Multiple readers + one writer (writer-preferring read/write lock)

> **Windows, macOS and Linux.** The engine has Windows-specific code paths (a `msvcrt` directory lock, a
> seek-based read path because Windows has no `os.pread`, and a compaction that never replaces or deletes a file
> that is still open). The full suite passes on Windows and Linux, and those code paths are additionally checked on
> Linux by forcing the portable read path and by emulating Windows' "cannot delete an open file" rule - see
> [Running on Windows](#running-on-windows-vs-code-no-installs).

> **Note on threads.** CPython's GIL means threads give *concurrency* (safe interleaving, overlapped I/O) but not CPU
> parallelism. See [DESIGN.md](DESIGN.md#12-python-specific-decisions).

## Quick start

Requires Python 3.9+ (developed and tested on 3.12; the CI workflow is configured for 3.9 - 3.13 on Linux, macOS
and Windows). Nothing to install: the project only uses the standard library, and the launcher scripts in the project
root (`demo.py`, `minikv_cli.py`, `minikv_server.py`, `run_tests.py`) set up the import path themselves.

```bash
python demo.py            # end-to-end demo
python run_tests.py       # full test suite (use `py` instead of `python` if that is how Python starts on your PC)
pip install -e .          # optional: installs the `minikv` and `minikv-server` commands
```

### Running on Windows (VS Code, no installs)

1. Unzip to a normal folder such as `C:\projects\minikv` (avoid OneDrive-synced folders: OneDrive locks files).
2. VS Code: **File -> Open Folder** -> pick the `minikv` folder. Select your Python interpreter if VS Code asks
   (`Ctrl+Shift+P` -> *Python: Select Interpreter*).
3. Open the terminal (`` Ctrl+` ``) and run:
   ```powershell
   python run_tests.py          # expect: 61 tests, 0 failures, 0 errors
   python demo.py               # expect: ... verify : all records pass CRC / OK
   python minikv_cli.py --dir data
   ```
4. Server + client: terminal 1 `python minikv_server.py --dir data --port 6399`, terminal 2 `python client_demo.py`.
5. Optional: the **Run and Debug** panel has ready-made launch entries (Demo, Interactive shell, TCP server, Run all
   tests), and the **Testing** panel discovers the `unittest` tests automatically.

### As a library

```python
from minikv import MiniKV, Options, FsyncPolicy

with MiniKV("./data", Options(fsync_policy=FsyncPolicy.ALWAYS)) as db:
    db.put("user:1", "Ada")
    db.put("session:9", b"\x00\x01", ttl=30)          # expires in 30 s
    print(db.get("user:1"))                            # b'Ada'
    print(db.contains_key("user:2"))                   # False
    db.delete("user:1")

    with db.batch() as b:                              # atomic: all or nothing, even across a crash
        b.put("a", "1").put("b", "2").delete("c")

    print(db.scan("user:"))                            # [(key, value), ...] sorted by key
    with db.snapshot() as snap:                        # consistent point-in-time view
        for key, value in snap:
            ...
    db.compact()                                       # reclaim space from overwritten/deleted keys
    print(db.stats())
```

Keys and values are `bytes` (a `str` is encoded as UTF-8); `get` returns `bytes`.

### Interactive CLI

```text
$ python -m minikv --dir ./data
minikv> SET name "Ada Lovelace"
OK
minikv> SET token abc EX 60
OK
minikv> GET name
Ada Lovelace
minikv> SCAN
name => Ada Lovelace
token => abc
(2 entries)
minikv> STATS
minikv> COMPACT
minikv> EXIT
```

### TCP server and client

```bash
python -m minikv.server --dir ./data --port 6399 --workers 16 --fsync interval
```

```python
from minikv.client import MiniKVClient

with MiniKVClient("127.0.0.1", 6399) as c:
    c.set("k", "v", ex=60)
    c.get("k")      # b'v'
    c.ttl("k")      # 60  (-1 = no expiry, -2 = missing)
    c.delete("k")   # 1
```

The protocol is a subset of Redis RESP2, so `redis-cli -p 6399` also works. Commands:
`PING [msg]`, `SET key value [EX s | PX ms]`, `GET key`, `DEL key [key...]`, `EXISTS key [key...]`,
`TTL key`, `QUIT`. Inline commands (`printf 'PING\r\n' | nc localhost 6399`) work too.

## Architecture

```mermaid
flowchart LR
    subgraph Interfaces
      CLI[CLI shell]
      SRV[TCP server<br/>thread pool]
      LIB[Embedded API]
    end
    CLI --> API
    SRV --> API
    LIB --> API
    API[MiniKV engine<br/>RWLock] --> IDX[(In-memory index<br/>key → segment, offset, length, expiry)]
    API --> ACT[Active segment<br/>append-only]
    IDX -. points into .-> SEALED
    ACT -- rotate at max size<br/>fsync + hint file --> SEALED[Sealed segments<br/>immutable + .hint files]
    CMP[Compaction] -- copies live records --> MERGED[Merged segments]
    SEALED --> CMP
    MERGED -- manifest commit +<br/>atomic rename + index swap --> SEALED
    BG[Background threads<br/>fsync · TTL sweep · auto-compact] --> API
```

Data directory layout:

```text
data/
  00000001.data  00000001.hint     sealed segment + its hint file
  00000002.data  00000002.hint
  00000003.data                    active segment (no hint until sealed)
  LOCK                             flock(2) - one process per directory
  MERGE_MANIFEST                   exists only while a compaction is being committed
```

### Record format

All integers big-endian. The CRC covers every byte after the CRC field.

```text
 0        4          12         20      21       25       29
 +--------+----------+----------+-------+--------+--------+-----------+-------------+
 | crc32  | timestamp| expire_at| flags | key_len| val_len|    key    |    value    |
 | 4 B    | 8 B (ms) | 8 B (ms) | 1 B   | 4 B    | 4 B    | key_len B | val_len B   |
 +--------+----------+----------+-------+--------+--------+-----------+-------------+
 flags: 0x01 = tombstone (delete)   0x02 = batch container
 expire_at: absolute epoch ms; 0 = never expires
```

An atomic **batch** is one container record (`flags=0x02`, empty key) whose value is a concatenation of
ordinary records. One CRC protects the whole container, so after a crash the batch either replays
completely or is discarded completely.

```mermaid
flowchart LR
    subgraph Batch container record
      H[header<br/>flags=BATCH, key_len=0] --> R1[record: put a] --> R2[record: put b] --> R3[record: delete c]
    end
```

### Write path

1. Validate/encode the record (CRC32 over header + key + value) *outside* the lock.
2. Take the **write lock**. If the active segment would exceed `max_segment_bytes`, **rotate**: fsync it,
   write its hint file, open `N+1`.
3. `write()` the record to the end of the active segment (a failed write is truncated back, never left half-written).
4. Update the in-memory index (`key → (segment, offset, length, expiry)`).
5. Apply the fsync policy: `ALWAYS` fsyncs before returning; `INTERVAL` marks the segment dirty for the
   background thread; `OS` leaves it to the kernel.

Deletes append a tombstone (only if the key exists) and remove the key from the index.

### Read path

1. Take the **read lock** just long enough to look up the index entry and pin the segment (reference count).
2. Release the lock; `pread()` exactly `length` bytes - one disk read, no seek contention.
3. Decode, **verify the CRC**, check the stored key matches, return the value. A mismatch raises `CorruptionError`.
4. If the entry has expired, treat it as missing and drop it from the index (lazy expiry).

### Recovery (on open)

1. Take the directory `flock`. Finish or discard any interrupted compaction (see below). Delete `*.tmp`/`*.merge` leftovers.
2. For each segment in id order: if a valid hint file exists *and* records the same data-file size, load the
   index entries from it; otherwise **scan** the segment, validating every record's CRC.
3. If a scan hits an invalid record in the **last** segment (the only one a crash can tear), `ftruncate` the
   file to the last good byte. Corruption in an **older sealed** segment raises `CorruptionError`
   (`RecoveryMode.STRICT`, default) or keeps the readable prefix and reports it (`RecoveryMode.SALVAGE`).
4. Replay entries in order: tombstones and expired records remove the key; everything else sets it.
5. Open a fresh active segment. Empty segments are deleted.

`db.recovery_report` tells you exactly what happened (hints used, segments scanned, bytes truncated, warnings).

### Compaction

```mermaid
sequenceDiagram
    participant C as Compactor
    participant L as Index / lock
    participant D as Disk
    C->>L: (write lock, brief) seal active segment, pick all sealed segments
    C->>L: (read lock, brief) snapshot index entries that point into them
    C->>D: copy live records → NNNNNNNN.data.merge + .hint.merge, fsync   (no locks held)
    C->>D: write MERGE_MANIFEST (tmp + fsync + rename)  ← commit point
    C->>D: rename .merge files to their final names (brand-new ids), delete obsolete segments when no reader has them open
    loop chunks of 5,000 keys
        C->>L: (write lock, brief) if index entry unchanged → point it at the new segment
    end
    C->>L: swap segment registry, retire old segment objects (closed when last reader leaves)
```

* Reads and writes continue during the long copy phase; writers only wait for the short chunked swaps.
* A key overwritten or deleted *during* compaction keeps its newer state (the swap is a compare-and-set on the old entry).
* Old files are only closed when no reader or snapshot still references them.
* Outputs always get **brand-new segment ids** (the new active segment's id jumps ahead to leave room), so compaction never
  replaces an existing file - which also makes it work on Windows, where an open file cannot be replaced or deleted.
* If an old segment is still pinned (a reader or open snapshot) when compaction finishes, its files are deleted when the
  last reader leaves and the manifest is kept until then, so a crash in between can never resurrect deleted keys.
* A crash before the manifest leaves only discardable `.merge` files; a crash after it is completed on the next open.

## Trade-offs vs LSM-tree and B-tree stores

| | **MiniKV (Bitcask-style)** | **LSM-tree** (LevelDB, RocksDB) | **B-tree** (LMDB, SQLite, InnoDB) |
|---|---|---|---|
| Write cost | One sequential append | Sequential append + background merges (write amplification across levels) | Random in-place page updates + WAL |
| Point read | 1 index lookup + 1 disk read | Memtable + several SSTables, Bloom filters help | O(log n) page reads, often cached |
| Range / ordered scan | **Weak**: hash index is unordered; prefix scan is O(keys) in RAM | Strong: sorted runs | Strong: sorted leaves |
| Memory | **All keys in RAM** (the hard limit) | Small index/filters per file; data can far exceed RAM | Pages cached on demand |
| Startup | Rebuild index (fast with hints) | Replay WAL + open manifest | Usually instant |
| Space amplification | Garbage until compaction | Moderate | Fragmentation/free pages |
| Complexity | Very low - easy to reason about and test | High | High |

Choose this design when the key set fits in RAM, reads must be one seek, and writes are heavy. Choose an
LSM when you need ordered iteration or more keys than RAM; a B-tree for read-heavy workloads with range queries.

## What MiniKV does NOT do

* **No replication, no clustering, no failover** - a single process, a single directory.
* **No transactions across keys** beyond the atomic `WriteBatch`; no isolation levels, no multi-statement transactions.
* **The index must fit in RAM.** Python makes this more expensive than in a compiled language (each key is a
  `bytes` object plus a tuple). Measure with your own key sizes before committing to a capacity.
* **No range queries / ordered iteration without scanning.** `scan(prefix)` is O(number of keys).
* **No parallel CPU execution** (CPython GIL). Concurrency is safe; throughput is single-core bound.
* **No encryption or compression**, no authentication or TLS on the TCP server (bind it to localhost).
* **Not proven against power loss on every filesystem/disk.** `FsyncPolicy.ALWAYS` calls `fsync` (and fsyncs the
  directory on file creation/rename); drives that lie about flushing can still lose data. Tests kill the *process*
  (SIGKILL) and tear files byte-by-byte; they do not pull the plug.
* **Windows durability caveat.** Directory fsync is a no-op on Windows, so crash-durability of *file creation/rename*
  relies on NTFS journaling. macOS is covered by CI but has not been run by hand.
* **One file descriptor per segment.** Choose `max_segment_bytes` so segment counts stay far below `ulimit -n`.
* **The TCP server is thread-per-connection from a fixed pool** - more simultaneous connections than workers wait in line.

## Testing

```bash
python run_tests.py                      # any OS, no setup
make verify                              # Linux/macOS: clean + byte-compile + full suite

# Extra validation of the Windows code paths from Linux/macOS:
MINIKV_FORCE_PORTABLE_IO=1 python run_tests.py          # no os.pread, like Windows
MINIKV_TEST_WINDOWS_SEMANTICS=1 python run_tests.py     # open files cannot be deleted/renamed (Linux only)
```

The suite is **61 tests** (stdlib `unittest`, no dependencies), covering: CRUD/overwrite/delete, prefix scan, TTL
(fake clock *and* real clock plus the background sweeper), persistence across close/reopen, hint-file use and fallback,
stale/corrupt hints, crash simulation (**every** truncation size 1-89 bytes, random garbage appended, torn batches,
multi-segment crashes, and a real `SIGKILL` of a writer process with `fsync=ALWAYS`), corruption detection (every
single-bit flip in a record, flipped bytes at startup and at read time, salvage mode), compaction (identical data,
disk reduced, reads and writes during compaction, writes racing the swap, interrupted compaction at two different
points, files pinned by an open snapshot under emulated Windows rules, background auto-compaction), an 8-thread mixed workload checked against per-thread reference models with a
compactor running, a 12,000-operation randomized model-based test against a `dict`, and the server/protocol/client/CLI.

## Benchmarks

`benchmarks/bench.py` measures sequential writes, random reads, a mixed 80/20 workload
(each with the three fsync policies where relevant) and startup recovery time for 1,000,000 keys (with hint files
and by full scan). Run it on your machine:

```bash
python benchmarks/bench.py --markdown BENCHMARKS.md                  # any OS (Windows: use `py` if needed)
python benchmarks/bench.py --markdown BENCHMARKS.md --tmpdir D:\\bench   # benchmark a specific disk
python benchmarks/bench.py --quick                                   # tiny smoke run, do not report
scripts/run_benchmarks.sh                                            # Linux/macOS shortcut
```

The committed `BENCHMARKS.md` contains only placeholders (`⟦ MEASURE ME ⟧`); no numbers are invented.

## Project layout

```text
run_tests.py  demo.py  minikv_cli.py  minikv_server.py  client_demo.py   (no-setup launchers, work on Windows)
src/minikv/   store.py (engine) · record.py · segment.py · hint.py · scan.py · rwlock.py · options.py
              server.py · client.py · protocol.py · cli.py
tests/        61 unittest tests (+ winsim.py: Windows file-semantics emulation)
benchmarks/   bench.py
scripts/      run_benchmarks.sh
DESIGN.md     the reasoning behind each decision
```

## Ideas for future work

* **Group commit** so `fsync=ALWAYS` amortizes one fsync across concurrent writers.
* **Partial compaction** with per-segment garbage statistics (merge only the dirtiest segments) to cut write amplification.
* Store a **CRC of the data file in the hint** (or verify hints lazily in the background) to catch bit rot at startup.
* **Sorted secondary structure** (e.g. a skip list or sorted key array) for efficient prefix/range scans.
* Value **compression** and optional **encryption at rest**.
* Memory-compact index (e.g. `array`/`numpy`-backed open addressing, or a native extension) to lower the per-key cost.
* An **asyncio/selectors** server so connections are not bound to pool threads; pipelining and `MGET`/`MSET`.
* Single-writer **replication** by shipping sealed segments or tailing the log.
* Multi-process access (read-only followers using the immutable segments).
