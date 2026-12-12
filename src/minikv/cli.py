"""Interactive CLI: SET, GET, DEL, SCAN, STATS, COMPACT, EXIT (plus TTL/HELP conveniences)."""
from __future__ import annotations

import argparse
import json
import shlex
import sys
from typing import List, Optional, TextIO

from .errors import MiniKVError
from .options import FsyncPolicy, Options
from .store import MiniKV

HELP = """Commands:
  SET key value [EX seconds]   store a value (optionally expiring)
  GET key                      print a value
  DEL key                      delete a key
  SCAN [prefix] [LIMIT n]      list key/value pairs with the prefix
  TTL key                      remaining seconds (-1 no expiry, -2 missing)
  STATS                        engine statistics
  COMPACT                      merge segments now
  HELP | EXIT
"""


def _show(b: bytes) -> str:
    try:
        return b.decode("utf-8")
    except UnicodeDecodeError:
        return repr(b)


def run_command(db: MiniKV, line: str, out: TextIO) -> bool:
    """Execute one command line. Returns False when the session should end."""
    try:
        parts = shlex.split(line)
    except ValueError as exc:
        print(f"(error) {exc}", file=out)
        return True
    if not parts:
        return True
    cmd, args = parts[0].upper(), parts[1:]
    try:
        if cmd in ("EXIT", "QUIT"):
            return False
        if cmd == "HELP":
            print(HELP, file=out, end="")
        elif cmd == "SET":
            if len(args) == 2:
                db.put(args[0], args[1])
            elif len(args) == 4 and args[2].upper() == "EX":
                db.put(args[0], args[1], ttl=float(args[3]))
            else:
                print("usage: SET key value [EX seconds]", file=out)
                return True
            print("OK", file=out)
        elif cmd == "GET":
            if len(args) != 1:
                print("usage: GET key", file=out)
            else:
                v = db.get(args[0])
                print("(nil)" if v is None else _show(v), file=out)
        elif cmd in ("DEL", "DELETE"):
            if len(args) != 1:
                print("usage: DEL key", file=out)
            else:
                print(1 if db.delete(args[0]) else 0, file=out)
        elif cmd == "SCAN":
            prefix, limit = "", None
            rest = list(args)
            if len(rest) >= 2 and rest[-2].upper() == "LIMIT":
                limit = int(rest[-1])
                rest = rest[:-2]
            if rest:
                prefix = rest[0]
            rows = db.scan(prefix, limit)
            for k, v in rows:
                print(f"{_show(k)} => {_show(v)}", file=out)
            print(f"({len(rows)} entries)", file=out)
        elif cmd == "TTL":
            if len(args) != 1:
                print("usage: TTL key", file=out)
            else:
                ms = db.ttl_ms(args[0])
                print(-2 if ms is None else (-1 if ms == -1 else -(-ms // 1000)), file=out)
        elif cmd == "STATS":
            print(json.dumps(db.stats(), indent=2), file=out)
        elif cmd == "COMPACT":
            r = db.compact()
            if r is None:
                print("nothing to compact", file=out)
            else:
                print(f"compacted {r.segments_before} -> {r.segments_after} segments, "
                      f"reclaimed {r.reclaimed_bytes} bytes in {r.duration_s:.3f}s", file=out)
        else:
            print(f"(error) unknown command '{cmd}' - try HELP", file=out)
    except (MiniKVError, ValueError) as exc:
        print(f"(error) {exc}", file=out)
    return True


def repl(db: MiniKV, inp: TextIO, out: TextIO, prompt: bool = False) -> None:
    while True:
        if prompt:
            out.write("minikv> ")
            out.flush()
        line = inp.readline()
        if not line:
            break
        if not run_command(db, line, out):
            break


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(prog="minikv", description="MiniKV interactive shell")
    p.add_argument("--dir", default="./minikv-data", help="data directory (default ./minikv-data)")
    p.add_argument("--fsync", choices=[x.value for x in FsyncPolicy], default="interval")
    a = p.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):   # never crash on non-UTF-8 consoles (e.g. Windows cp1252)
        try:
            stream.reconfigure(errors="replace")
        except (AttributeError, ValueError):
            pass
    with MiniKV(a.dir, Options(fsync_policy=FsyncPolicy(a.fsync))) as db:
        interactive = sys.stdin.isatty()
        if interactive:
            print(f"MiniKV - {len(db)} keys loaded from {db.dir}. Type HELP.")
        try:
            repl(db, sys.stdin, sys.stdout, prompt=interactive)
        except KeyboardInterrupt:
            print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
