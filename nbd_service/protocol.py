"""Protocol-level constants, replies and resource limits."""

from dataclasses import dataclass
from typing import Optional


class Op:
    """NBD-style operation codes."""

    READ = 0
    WRITE = 1
    FLUSH = 2
    TRIM = 3
    DISCONNECT = 4


@dataclass(frozen=True)
class Reply:
    """The result of a completed request.

    ``ok`` is only True when the operation has genuinely completed: writes and
    trims are durable in the journal/volume, flushes have reached the volume.
    """

    request_id: int
    op: int
    ok: bool
    generation_id: int
    code: Optional[str] = None
    data: Optional[bytes] = None


@dataclass(frozen=True)
class Limits:
    """Hard upper bounds for all server-held state.

    Every bound is enforced by a counter or semaphore, so server memory has a
    real ceiling regardless of client behaviour.
    """

    max_exports: int = 1024
    max_connections_per_generation: int = 1024
    max_inflight_per_generation: int = 1024
    max_flush_waiters_per_generation: int = 256
    max_journal_entries_per_export: int = 4096
    # Timeout (seconds) for acquiring an inflight/flush slot. A timeout raises
    # LimitExceeded instead of queueing an unbounded number of waiters.
    slot_acquire_timeout: float = 1.0
