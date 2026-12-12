"""Threaded TCP server speaking a Redis-like protocol.

Commands: PING [msg], SET key value [EX seconds | PX millis], GET key, DEL key [key ...],
EXISTS key, TTL key, QUIT.  TTL replies like Redis: seconds remaining, -1 = no expiry,
-2 = no such key.

Concurrency model: one accept loop plus a fixed-size ThreadPoolExecutor; each worker
serves one connection at a time until it closes or goes idle. Extra connections wait in
the pool's queue (documented limitation - this is a teaching-grade server, not an
event loop).
"""
from __future__ import annotations

import argparse
import logging
import math
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import List, Optional

from .errors import CorruptionError, ProtocolError
from .options import FsyncPolicy, Options
from .protocol import ErrorReply, Reply, SimpleString, encode_reply, read_request
from .store import MiniKV

log = logging.getLogger("minikv.server")


class MiniKVServer:
    def __init__(self, store: MiniKV, host: str = "127.0.0.1", port: int = 6399,
                 workers: int = 16, idle_timeout_s: float = 300.0):
        self.store = store
        self.host = host
        self._requested_port = port
        self.workers = workers
        self.idle_timeout_s = idle_timeout_s
        self._sock: Optional[socket.socket] = None
        self._pool: Optional[ThreadPoolExecutor] = None
        self._thread: Optional[threading.Thread] = None
        self._stopping = threading.Event()
        self._conns: set = set()
        self._conns_lock = threading.Lock()

    @property
    def port(self) -> int:
        return self._sock.getsockname()[1] if self._sock else self._requested_port

    def start(self) -> "MiniKVServer":
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((self.host, self._requested_port))
        s.listen(128)
        s.settimeout(0.2)
        self._sock = s
        self._pool = ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="minikv-conn")
        self._thread = threading.Thread(target=self._accept_loop, name="minikv-accept", daemon=True)
        self._thread.start()
        return self

    def _accept_loop(self) -> None:
        assert self._sock is not None and self._pool is not None
        while not self._stopping.is_set():
            try:
                conn, _addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            with self._conns_lock:
                self._conns.add(conn)
            self._pool.submit(self._serve, conn)

    def _serve(self, conn: socket.socket) -> None:
        conn.settimeout(self.idle_timeout_s)
        f = conn.makefile("rb")
        try:
            while not self._stopping.is_set():
                try:
                    args = read_request(f)
                except ProtocolError as exc:
                    conn.sendall(encode_reply(ErrorReply(f"ERR Protocol error: {exc}")))
                    break
                if args is None:
                    break
                if not args:
                    continue
                reply, close = self.execute(args)
                conn.sendall(encode_reply(reply))
                if close:
                    break
        except (OSError, socket.timeout):
            pass
        finally:
            try:
                f.close()
                conn.close()
            finally:
                with self._conns_lock:
                    self._conns.discard(conn)

    def execute(self, args: List[bytes]):
        """Run one command. Returns (reply, close_connection)."""
        cmd = args[0].upper()
        rest = args[1:]
        try:
            if cmd == b"PING":
                return (rest[0] if rest else SimpleString("PONG")), False
            if cmd == b"SET":
                if len(rest) not in (2, 4):
                    return self._arity("set"), False
                ttl = None
                if len(rest) == 4:
                    opt = rest[2].upper()
                    try:
                        n = int(rest[3])
                    except ValueError:
                        return ErrorReply("ERR value is not an integer or out of range"), False
                    if n <= 0 or opt not in (b"EX", b"PX"):
                        return ErrorReply("ERR syntax error or invalid expire time"), False
                    ttl = n if opt == b"EX" else n / 1000.0
                self.store.put(rest[0], rest[1], ttl=ttl)
                return SimpleString("OK"), False
            if cmd == b"GET":
                if len(rest) != 1:
                    return self._arity("get"), False
                return self.store.get(rest[0]), False
            if cmd == b"DEL":
                if not rest:
                    return self._arity("del"), False
                return sum(1 for k in rest if self.store.delete(k)), False
            if cmd == b"EXISTS":
                if not rest:
                    return self._arity("exists"), False
                return sum(1 for k in rest if self.store.contains_key(k)), False
            if cmd == b"TTL":
                if len(rest) != 1:
                    return self._arity("ttl"), False
                ms = self.store.ttl_ms(rest[0])
                if ms is None:
                    return -2, False
                return (-1 if ms == -1 else math.ceil(ms / 1000.0)), False
            if cmd == b"QUIT":
                return SimpleString("OK"), True
            return ErrorReply(f"ERR unknown command '{args[0].decode(errors='replace')}'"), False
        except ValueError as exc:
            return ErrorReply(f"ERR {exc}"), False
        except CorruptionError as exc:
            return ErrorReply(f"ERR data corruption: {exc}"), False
        except Exception as exc:  # never let a bad request kill the worker
            log.exception("command failed")
            return ErrorReply(f"ERR internal error: {type(exc).__name__}"), False

    @staticmethod
    def _arity(name: str) -> ErrorReply:
        return ErrorReply(f"ERR wrong number of arguments for '{name}' command")

    def stop(self) -> None:
        self._stopping.set()
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
        with self._conns_lock:
            conns = list(self._conns)
        for c in conns:
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        if self._thread:
            self._thread.join(timeout=2)
        if self._pool:
            self._pool.shutdown(wait=True)

    def serve_forever(self) -> None:
        self.start()
        try:
            while not self._stopping.wait(0.5):
                pass
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(prog="minikv-server", description="MiniKV TCP server")
    p.add_argument("--dir", required=True, help="data directory")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=6399)
    p.add_argument("--workers", type=int, default=16, help="thread pool size (= max concurrent connections)")
    p.add_argument("--fsync", choices=[x.value for x in FsyncPolicy], default="interval")
    p.add_argument("--segment-mb", type=int, default=64)
    p.add_argument("--auto-compact", type=float, default=0.0, help="check interval in seconds (0 = off)")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    opts = Options(max_segment_bytes=a.segment_mb * 1024 * 1024, fsync_policy=FsyncPolicy(a.fsync),
                   auto_compact_interval_s=a.auto_compact)
    store = MiniKV(a.dir, opts)
    server = MiniKVServer(store, a.host, a.port, a.workers).start()
    log.info("listening on %s:%d (%d keys loaded)", a.host, server.port, len(store))
    try:
        while not server._stopping.wait(0.5):
            pass
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
