#!/usr/bin/env sh
# Runs the full benchmark suite on THIS machine and (re)writes BENCHMARKS.md with the measured numbers.
# Pass --tmpdir /path/on/the/disk/you/care/about to benchmark a specific device.
# Extra args are forwarded to benchmarks/bench.py (e.g. --quick, --only write, --repeats 5).
set -eu
cd "$(dirname "$0")/.."
PYTHON="${PYTHON:-python3}"
exec "$PYTHON" benchmarks/bench.py --markdown BENCHMARKS.md --json benchmarks/results.json "$@"
