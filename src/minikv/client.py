"""A small blocking client for the MiniKV (Redis-like) TCP server."""
from __future__ import annotations

import socket
from typing import Optional, Union

from .errors import MiniKVError
from .protocol import ErrorReply, encode_command, read_reply


class MiniKVClientError(MiniKVError):
    """The server replied with an error."""


class MiniKVClient:
    def __init__(self, host: str = "127.0.0.1", port: int = 6399, timeout: float = 5.0):
        self._sock = socket.create_connection((host, port), timeout=timeout)
        self._sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._file = self._sock.makefile("rb")

    def _call(self, *args: Union[bytes, str, int]):
        self._sock.sendall(encode_command(*args))
        reply = read_reply(self._file)
        if isinstance(reply, ErrorReply):
            raise MiniKVClientError(str(reply))
        return reply

    def ping(self, message: Optional[Union[bytes, str]] = None):
        r = self._call("PING") if message is None else self._call("PING", message)
        return str(r) if not isinstance(r, bytes) else r

    def set(self, key: Union[bytes, str], value: Union[bytes, str], ex: Optional[int] = None,
            px: Optional[int] = None) -> bool:
        args: list = ["SET", key, value]
        if ex is not None:
            args += ["EX", ex]
        elif px is not None:
            args += ["PX", px]
        return str(self._call(*args)) == "OK"

    def get(self, key: Union[bytes, str]) -> Optional[bytes]:
        return self._call("GET", key)

    def delete(self, *keys: Union[bytes, str]) -> int:
        return self._call("DEL", *keys)

    def exists(self, *keys: Union[bytes, str]) -> int:
        return self._call("EXISTS", *keys)

    def ttl(self, key: Union[bytes, str]) -> int:
        return self._call("TTL", key)

    def close(self) -> None:
        try:
            self._sock.sendall(encode_command("QUIT"))
        except OSError:
            pass
        try:
            self._file.close()
            self._sock.close()
        except OSError:
            pass

    def __enter__(self) -> "MiniKVClient":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
