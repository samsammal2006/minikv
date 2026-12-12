"""MiniKV micro-benchmarks.

Measures, with warm-up and repeated runs on fresh directories:

* sequential writes        (per fsync policy)
* random reads
* mixed 80% read / 20% write workload (per fsync policy)
* startup recovery time    (with hint files and by full scan; default 1,000,000 keys)

It never prints or stores a number it did not measure. `--write-template` renders
BENCHMARKS.md with clearly marked placeholders and no results at all.

Usage:
    python benchmarks/bench.py --markdown BENCHMARKS.md          # full run
    python benchmarks/bench.py --quick --json /tmp/smoke.json    # tiny smoke run (not for reporting)
    python benchmarks/bench.py --write-template BENCHMARKS.md    # placeholders only
"""
from __future__ import annotations

import argparse
import datetime
import gc
import json
import os
import platform
import random
import shutil
import statistics
import sys
import tempfile
import time
from typing import Callable, Dict, List, Optional

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from minikv import FsyncPolicy, MiniKV, Options  # noqa: E402

VALUE = b"x" * 100
PLACEHOLDER = "⟦ MEASURE ME ⟧"


def make_key(i: int) -> bytes:
    return b"key-%010d" % i


def fresh_dir(base: Optional[str]) -> str:
    return tempfile.mkdtemp(prefix="minikv-bench-", dir=base)


def opts(policy: FsyncPolicy) -> Options:
    return Options(fsync_policy=policy, fsync_interval_ms=100, ttl_sweep_interval_s=0)


def timed(fn: Callable[[], int]) -> Dict[str, float]:
    gc.collect()
    t0 = time.perf_counter()
    n = fn()
    dt = time.perf_counter() - t0
    return {"ops": n, "seconds": dt, "ops_per_s": n / dt, "us_per_op": dt / n * 1e6}


def summarize(runs: List[Dict[str, float]]) -> Dict[str, float]:
    rates = [r["ops_per_s"] for r in runs]
    return {"ops": runs[0]["ops"], "runs": len(runs),
            "median_ops_per_s": statistics.median(rates), "min_ops_per_s": min(rates),
            "max_ops_per_s": max(rates),
            "median_us_per_op": statistics.median(r["us_per_op"] for r in runs)}


# --------------------------------------------------------------------------- scenarios
def bench_seq_write(policy: FsyncPolicy, n: int, repeats: int, base: Optional[str]) -> Dict[str, float]:
    def one() -> Dict[str, float]:
        d = fresh_dir(base)
        try:
            with MiniKV(d, opts(policy)) as db:
                for i in range(min(1000, n // 10)):          # warm-up (not measured)
                    db.put(make_key(i), VALUE)

                def run() -> int:
                    for i in range(n):
                        db.put(make_key(i), VALUE)
                    return n
                return timed(run)
        finally:
            shutil.rmtree(d, ignore_errors=True)
    return summarize([one() for _ in range(repeats)])


def _preload(db: MiniKV, keys: int) -> None:
    with db.batch() as b:
        for i in range(keys):
            b.put(make_key(i), VALUE)
            if len(b) >= 10_000:
                db.write(b)
                b.ops.clear()


def bench_random_read(keys: int, n: int, repeats: int, base: Optional[str]) -> Dict[str, float]:
    d = fresh_dir(base)
    try:
        with MiniKV(d, opts(FsyncPolicy.OS)) as db:
            _preload(db, keys)
            rng = random.Random(42)
            picks = [make_key(rng.randrange(keys)) for _ in range(n)]
            for k in picks[:min(2000, n)]:                   # warm-up
                db.get(k)

            def run() -> int:
                get = db.get
                for k in picks:
                    get(k)
                return n
            return summarize([timed(run) for _ in range(repeats)])
    finally:
        shutil.rmtree(d, ignore_errors=True)


def bench_mixed(policy: FsyncPolicy, keys: int, n: int, repeats: int, base: Optional[str]) -> Dict[str, float]:
    def one() -> Dict[str, float]:
        d = fresh_dir(base)
        try:
            with MiniKV(d, opts(policy)) as db:
                _preload(db, keys)
                rng = random.Random(7)
                plan = [(rng.random() < 0.8, make_key(rng.randrange(keys))) for _ in range(n)]

                def run() -> int:
                    for is_read, k in plan:
                        if is_read:
                            db.get(k)
                        else:
                            db.put(k, VALUE)
                    return n
                return timed(run)
        finally:
            shutil.rmtree(d, ignore_errors=True)
    return summarize([one() for _ in range(repeats)])


def bench_recovery(keys: int, repeats: int, base: Optional[str]) -> Dict[str, Dict[str, float]]:
    d = fresh_dir(base)
    try:
        t0 = time.perf_counter()
        with MiniKV(d, opts(FsyncPolicy.OS)) as db:
            _preload(db, keys)
        load_s = time.perf_counter() - t0
        out = {"load_seconds": load_s}
        for label, delete_hints in (("with_hints", False), ("full_scan", True)):
            if delete_hints:
                for n in os.listdir(d):
                    if n.endswith(".hint"):
                        os.unlink(os.path.join(d, n))
            times = []
            for _ in range(repeats):
                gc.collect()
                t0 = time.perf_counter()
                db = MiniKV(d, opts(FsyncPolicy.OS))
                times.append(time.perf_counter() - t0)
                assert len(db) == keys
                db.close()
                if delete_hints:  # close() rewrites the active hint; remove again so every run scans
                    for n in os.listdir(d):
                        if n.endswith(".hint"):
                            os.unlink(os.path.join(d, n))
            out[label] = {"keys": keys, "runs": repeats, "median_seconds": statistics.median(times),
                          "min_seconds": min(times), "max_seconds": max(times)}
        return out
    finally:
        shutil.rmtree(d, ignore_errors=True)


# --------------------------------------------------------------------------- reporting
def environment() -> Dict[str, str]:
    return {"date_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M"),
            "python": platform.python_version(), "implementation": platform.python_implementation(),
            "platform": platform.platform(), "machine": platform.machine(),
            "cpu_count": str(os.cpu_count())}


def fmt_rate(r: Optional[Dict[str, float]]) -> List[str]:
    if r is None:
        return [PLACEHOLDER] * 4
    return [f"{r['median_ops_per_s']:,.0f}", f"{r['min_ops_per_s']:,.0f}", f"{r['max_ops_per_s']:,.0f}",
            f"{r['median_us_per_op']:,.1f}"]


def render_markdown(results: Optional[Dict], env: Optional[Dict[str, str]], params: Optional[Dict]) -> str:
    r = results or {}
    lines = ["# MiniKV benchmarks", ""]
    if results is None:
        lines += ["> **No measurements are included in this file.** Every cell marked "
                  f"`{PLACEHOLDER}` is a placeholder for numbers *you* measure. Generate them with:",
                  ">", "> ```bash", "> python benchmarks/bench.py --markdown BENCHMARKS.md      # any OS",
                  "> scripts/run_benchmarks.sh                                 # Linux/macOS shortcut", "> ```", ""]
    else:
        lines += ["> Numbers below were produced by `benchmarks/bench.py` on the machine described next. "
                  "Anything still marked " f"`{PLACEHOLDER}` was not run.", ""]
    lines += ["## Environment", "", "| Item | Value |", "|---|---|"]
    e = env or {}
    for label, key in (("Date (UTC)", "date_utc"), ("Python", "python"), ("Implementation", "implementation"),
                       ("OS / platform", "platform"), ("Architecture", "machine"), ("CPU cores", "cpu_count")):
        lines.append(f"| {label} | {e.get(key, PLACEHOLDER)} |")
    lines.append(f"| Disk / filesystem (fill in by hand) | {PLACEHOLDER} |")
    lines.append("")
    if params:
        lines += ["Parameters: " + ", ".join(f"`{k}={v}`" for k, v in params.items()), ""]

    lines += ["## Throughput (operations per second; higher is better)", "",
              "100-byte values, 14-byte keys, 64 MiB segments. `ops/s` columns are median / min / max "
              "over the repeated runs; `µs/op` is the median.", "",
              "| Benchmark | fsync policy | median ops/s | min ops/s | max ops/s | µs/op |", "|---|---|---|---|---|---|"]
    rows = [("Sequential write", p.value, r.get("seq_write", {}).get(p.value)) for p in FsyncPolicy]
    rows.append(("Random read", "n/a", r.get("random_read")))
    rows += [("Mixed 80% read / 20% write", p.value, r.get("mixed", {}).get(p.value)) for p in FsyncPolicy]
    for name, pol, data in rows:
        lines.append(f"| {name} | {pol} | " + " | ".join(fmt_rate(data)) + " |")
    lines += ["", "## Startup recovery time (lower is better)", "",
              "| Keys | Strategy | median s | min s | max s |", "|---|---|---|---|---|"]
    rec = r.get("recovery")
    for label, text in (("with_hints", "hint files"), ("full_scan", "full segment scan (no hints)")):
        if rec:
            d = rec[label]
            lines.append(f"| {d['keys']:,} | {text} | {d['median_seconds']:.2f} | {d['min_seconds']:.2f} | "
                         f"{d['max_seconds']:.2f} |")
        else:
            lines.append(f"| 1,000,000 | {text} | {PLACEHOLDER} | {PLACEHOLDER} | {PLACEHOLDER} |")
    lines += ["", "## Notes on reading these numbers", "",
              "- CPython 3 holds the GIL, so throughput is single-core bound for these single-threaded loops.",
              "- `fsync always` measures your storage device's flush latency far more than MiniKV code.",
              "- Results depend heavily on disk, filesystem, and OS cache state; compare runs only on the same machine.",
              "- `recovery` measures `MiniKV(dir)` construction only (index rebuild), not data loading.", ""]
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--quick", action="store_true", help="tiny sizes for a smoke test (do not report these numbers)")
    ap.add_argument("--keys", type=int, default=100_000, help="preloaded keys for read/mixed benchmarks")
    ap.add_argument("--ops", type=int, default=100_000, help="operations per run (fsync=always is capped)")
    ap.add_argument("--always-ops", type=int, default=2_000, help="operations for fsync=always runs")
    ap.add_argument("--recovery-keys", type=int, default=1_000_000)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--only", choices=["write", "read", "mixed", "recovery"], action="append")
    ap.add_argument("--tmpdir", default=None, help="directory on the disk you want to measure")
    ap.add_argument("--markdown", help="write results to this Markdown file")
    ap.add_argument("--json", help="also write raw results as JSON")
    ap.add_argument("--write-template", help="write a placeholders-only Markdown file and exit")
    a = ap.parse_args(argv)

    if a.write_template:
        with open(a.write_template, "w", encoding="utf-8") as f:
            f.write(render_markdown(None, None, None))
        print(f"wrote placeholder template to {a.write_template}")
        return 0
    if a.quick:
        a.keys, a.ops, a.always_ops, a.recovery_keys, a.repeats = 2_000, 2_000, 100, 5_000, 2

    want = set(a.only or ["write", "read", "mixed", "recovery"])
    results: Dict[str, object] = {}
    env = environment()
    print(f"MiniKV benchmarks on Python {env['python']} ({env['platform']})", flush=True)

    def n_for(p: FsyncPolicy) -> int:
        return a.always_ops if p is FsyncPolicy.ALWAYS else a.ops

    if "write" in want:
        results["seq_write"] = {}
        for p in FsyncPolicy:
            print(f"  sequential write  fsync={p.value:<8} ...", end=" ", flush=True)
            s = bench_seq_write(p, n_for(p), a.repeats, a.tmpdir)
            results["seq_write"][p.value] = s
            print(f"{s['median_ops_per_s']:,.0f} ops/s", flush=True)
    if "read" in want:
        print("  random read ...", end=" ", flush=True)
        s = bench_random_read(a.keys, a.ops, a.repeats, a.tmpdir)
        results["random_read"] = s
        print(f"{s['median_ops_per_s']:,.0f} ops/s", flush=True)
    if "mixed" in want:
        results["mixed"] = {}
        for p in FsyncPolicy:
            print(f"  mixed 80/20       fsync={p.value:<8} ...", end=" ", flush=True)
            s = bench_mixed(p, a.keys, n_for(p), a.repeats, a.tmpdir)
            results["mixed"][p.value] = s
            print(f"{s['median_ops_per_s']:,.0f} ops/s", flush=True)
    if "recovery" in want:
        print(f"  recovery of {a.recovery_keys:,} keys (loading first) ...", flush=True)
        results["recovery"] = bench_recovery(a.recovery_keys, a.repeats, a.tmpdir)
        for label in ("with_hints", "full_scan"):
            print(f"    {label}: {results['recovery'][label]['median_seconds']:.2f} s", flush=True)

    params = {"keys": a.keys, "ops": a.ops, "always_ops": a.always_ops, "recovery_keys": a.recovery_keys,
              "repeats": a.repeats}
    if a.quick:
        params["QUICK_SMOKE_RUN"] = "do-not-report"
    if a.json:
        with open(a.json, "w", encoding="utf-8") as f:
            json.dump({"environment": env, "params": params, "results": results}, f, indent=2)
    if a.markdown:
        with open(a.markdown, "w", encoding="utf-8") as f:
            f.write(render_markdown(results, env, params))
        print(f"wrote {a.markdown}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
