"""MiniKV - a persistent, crash-safe, Bitcask-style key-value store in pure Python."""
import logging

from .errors import ClosedError, CorruptionError, MiniKVError, ProtocolError, StoreLockedError
from .options import FsyncPolicy, Options, RecoveryMode
from .store import CompactionResult, MiniKV, RecoveryReport, Snapshot, WriteBatch

logging.getLogger("minikv").addHandler(logging.NullHandler())

__version__ = "1.0.0"
__all__ = ["MiniKV", "Options", "FsyncPolicy", "RecoveryMode", "WriteBatch", "Snapshot",
           "CompactionResult", "RecoveryReport", "MiniKVError", "CorruptionError", "ClosedError",
           "StoreLockedError", "ProtocolError"]
