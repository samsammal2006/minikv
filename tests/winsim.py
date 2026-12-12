"""Emulates the Windows rule "a file that is open cannot be deleted, renamed or replaced".

Windows refuses these operations with PermissionError while any handle is open (unless it was
opened with FILE_SHARE_DELETE, which Python's os.open does not do). Linux allows them, so a
Linux-only test run would never notice code that relies on it. This module patches os.unlink /
os.remove / os.replace / os.rename to raise PermissionError whenever the target is open by this
process, so the same test-suite can check the Windows-safe code paths on any POSIX machine.

Linux only (uses /proc/self/fd). Enable for a whole run with MINIKV_TEST_WINDOWS_SEMANTICS=1.
"""
import contextlib
import os


def _open_paths():
    out = set()
    try:
        for fd in os.listdir("/proc/self/fd"):
            try:
                out.add(os.path.realpath(os.readlink(f"/proc/self/fd/{fd}")))
            except OSError:
                pass
    except OSError:
        pass
    return out


def _guard(path):
    if isinstance(path, (str, bytes, os.PathLike)) and os.path.realpath(path) in _open_paths():
        raise PermissionError(13, "simulated Windows sharing violation (file is open)", str(path))


_active = {"on": False}


@contextlib.contextmanager
def windows_semantics():
    if _active["on"] or not os.path.isdir("/proc/self/fd"):
        yield
        return
    real = {n: getattr(os, n) for n in ("unlink", "remove", "replace", "rename")}

    def unlink(path, *a, **k):
        if k.get("dir_fd") is None:
            _guard(path)
        return real["unlink"](path, *a, **k)

    def remove(path, *a, **k):
        if k.get("dir_fd") is None:
            _guard(path)
        return real["remove"](path, *a, **k)

    def replace(src, dst, *a, **k):
        _guard(src)
        if os.path.exists(dst):
            _guard(dst)
        return real["replace"](src, dst, *a, **k)

    def rename(src, dst, *a, **k):
        _guard(src)
        if os.path.exists(dst):
            _guard(dst)
        return real["rename"](src, dst, *a, **k)

    os.unlink, os.remove, os.replace, os.rename = unlink, remove, replace, rename
    _active["on"] = True
    try:
        yield
    finally:
        for n, f in real.items():
            setattr(os, n, f)
        _active["on"] = False


def enable_globally():
    cm = windows_semantics()
    cm.__enter__()
