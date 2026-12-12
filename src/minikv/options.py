"""Configuration for a MiniKV store."""
from __future__ import annotations

import enum
from dataclasses import dataclass


class FsyncPolicy(enum.Enum):
    ALWAYS = "always"      # fsync before every write/batch returns (durable, slowest)
    INTERVAL = "interval"  # background fsync every `fsync_interval_ms`
    OS = "os"              # never fsync except on rotate/close; the OS flushes when it wants


class RecoveryMode(enum.Enum):
    STRICT = "strict"      # corruption inside a sealed segment raises CorruptionError
    SALVAGE = "salvage"    # keep records before the damage, skip the rest, report it


@dataclass
class Options:
    max_segment_bytes: int = 64 * 1024 * 1024
    fsync_policy: FsyncPolicy = FsyncPolicy.INTERVAL
    fsync_interval_ms: int = 100
    recovery_mode: RecoveryMode = RecoveryMode.STRICT
    use_hint_files: bool = True
    # TTL
    ttl_sweep_interval_s: float = 1.0      # 0 disables the sweeper thread (lazy expiry still works)
    # automatic compaction (background); 0 interval disables it
    auto_compact_interval_s: float = 0.0
    auto_compact_garbage_ratio: float = 0.5
    auto_compact_min_bytes: int = 1024 * 1024

    def validate(self) -> None:
        if self.max_segment_bytes < 64:
            raise ValueError("max_segment_bytes must be >= 64")
        if self.fsync_interval_ms <= 0:
            raise ValueError("fsync_interval_ms must be positive")
        if not 0.0 < self.auto_compact_garbage_ratio < 1.0:
            raise ValueError("auto_compact_garbage_ratio must be in (0, 1)")
