"""Redis-compatible wire protocol subset (RESP2).

Requests are either RESP arrays of bulk strings (binary safe; what redis-cli and
``MiniKVClient`` send) or "inline" whitespace-separated lines (handy for ``nc``).
Replies: ``+OK`` simple strings, ``-ERR ...`` errors, ``:n`` integers, ``$n`` bulk
strings (``$-1`` = nil).
"""
from __future__ import annotations

from typing import BinaryIO, List, Optional, Union

from .errors import ProtocolError

MAX_LINE = 64 * 1024
MAX_BULK = 64 * 1024 * 1024
MAX_ARGS = 1024

Reply = Union[None, int, bytes, "SimpleString", "ErrorReply"]


class SimpleString(str):
    pass


class ErrorReply(str):
    pass


def encode_command(*args: Union[bytes, str, int]) -> bytes:
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode("utf-8")
        out.append(b"$%d\r\n%s\r\n" % (len(b), b))
    return b"".join(out)


def _readline(f: BinaryIO) -> Optional[bytes]:
    line = f.readline(MAX_LINE + 1)
    if not line:
        return None
    if len(line) > MAX_LINE:
        raise ProtocolError("line too long")
    if not line.endswith(b"\n"):
        return None  # connection closed mid-line
    return line.rstrip(b"\r\n")


def read_request(f: BinaryIO) -> Optional[List[bytes]]:
    """Read one request. Returns None on EOF; [] for a blank inline line."""
    line = _readline(f)
    if line is None:
        return None
    if not line.startswith(b"*"):
        return line.split()  # inline command
    try:
        n = int(line[1:])
    except ValueError:
        raise ProtocolError("invalid multibulk length") from None
    if n < 0 or n > MAX_ARGS:
        raise ProtocolError("invalid multibulk length")
    args: List[bytes] = []
    for _ in range(n):
        header = _readline(f)
        if header is None:
            return None
        if not header.startswith(b"$"):
            raise ProtocolError("expected bulk string")
        try:
            size = int(header[1:])
        except ValueError:
            raise ProtocolError("invalid bulk length") from None
        if size < 0 or size > MAX_BULK:
            raise ProtocolError("invalid bulk length")
        data = f.read(size + 2)
        if len(data) != size + 2 or data[-2:] != b"\r\n":
            return None
        args.append(data[:-2])
    return args


def encode_reply(r: Reply) -> bytes:
    if r is None:
        return b"$-1\r\n"
    if isinstance(r, ErrorReply):
        return b"-" + str(r).encode() + b"\r\n"
    if isinstance(r, SimpleString):
        return b"+" + str(r).encode() + b"\r\n"
    if isinstance(r, bool):
        return b":%d\r\n" % int(r)
    if isinstance(r, int):
        return b":%d\r\n" % r
    return b"$%d\r\n%s\r\n" % (len(r), r)


def read_reply(f: BinaryIO) -> Reply:
    line = _readline(f)
    if line is None:
        raise ProtocolError("connection closed")
    kind, rest = line[:1], line[1:]
    if kind == b"+":
        return SimpleString(rest.decode())
    if kind == b"-":
        return ErrorReply(rest.decode())
    if kind == b":":
        return int(rest)
    if kind == b"$":
        n = int(rest)
        if n < 0:
            return None
        data = f.read(n + 2)
        if len(data) != n + 2:
            raise ProtocolError("connection closed")
        return data[:-2]
    raise ProtocolError(f"unexpected reply type {kind!r}")
