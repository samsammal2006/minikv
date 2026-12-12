"""Exception hierarchy for MiniKV."""


class MiniKVError(Exception):
    """Base class for all MiniKV errors."""


class CorruptionError(MiniKVError):
    """A record failed validation (bad CRC, impossible lengths, key mismatch)."""


class ClosedError(MiniKVError):
    """Operation attempted on a closed store."""


class StoreLockedError(MiniKVError):
    """Another process (or store instance) already has this directory open."""


class ProtocolError(MiniKVError):
    """Malformed request/response on the TCP protocol."""
