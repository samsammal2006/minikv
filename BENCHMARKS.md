# MiniKV benchmarks

> **No measurements are included in this file.** Every cell marked `⟦ MEASURE ME ⟧` is a placeholder for numbers *you* measure. Generate them with:
>
> ```bash
> python benchmarks/bench.py --markdown BENCHMARKS.md      # any OS
> scripts/run_benchmarks.sh                                 # Linux/macOS shortcut
> ```

## Environment

| Item | Value |
|---|---|
| Date (UTC) | ⟦ MEASURE ME ⟧ |
| Python | ⟦ MEASURE ME ⟧ |
| Implementation | ⟦ MEASURE ME ⟧ |
| OS / platform | ⟦ MEASURE ME ⟧ |
| Architecture | ⟦ MEASURE ME ⟧ |
| CPU cores | ⟦ MEASURE ME ⟧ |
| Disk / filesystem (fill in by hand) | ⟦ MEASURE ME ⟧ |

## Throughput (operations per second; higher is better)

100-byte values, 14-byte keys, 64 MiB segments. `ops/s` columns are median / min / max over the repeated runs; `µs/op` is the median.

| Benchmark | fsync policy | median ops/s | min ops/s | max ops/s | µs/op |
|---|---|---|---|---|---|
| Sequential write | always | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ |
| Sequential write | interval | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ |
| Sequential write | os | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ |
| Random read | n/a | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ |
| Mixed 80% read / 20% write | always | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ |
| Mixed 80% read / 20% write | interval | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ |
| Mixed 80% read / 20% write | os | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ |

## Startup recovery time (lower is better)

| Keys | Strategy | median s | min s | max s |
|---|---|---|---|---|
| 1,000,000 | hint files | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ |
| 1,000,000 | full segment scan (no hints) | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ | ⟦ MEASURE ME ⟧ |

## Notes on reading these numbers

- CPython 3 holds the GIL, so throughput is single-core bound for these single-threaded loops.
- `fsync always` measures your storage device's flush latency far more than MiniKV code.
- Results depend heavily on disk, filesystem, and OS cache state; compare runs only on the same machine.
- `recovery` measures `MiniKV(dir)` construction only (index rebuild), not data loading.
