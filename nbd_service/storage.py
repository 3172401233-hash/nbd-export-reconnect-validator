"""Durable storage primitives: a block volume and an idempotent journal.

The volume models one physical device's data blocks plus a flush barrier.
The journal stores exactly-once outcomes for mutating requests so that:

* a request whose reply was lost can be retried with the same request id and
  resolves to the same outcome without being applied twice;
* a request that durably completed can never be reported as failed/undecided;
* an undecided request is never reported as successful.
"""

import threading
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, Optional, Tuple

from nbd_service.errors import LimitExceeded, OffsetOutOfRange, RequestUndecided


class EntryState(Enum):
    DONE = "done"
    PENDING = "pending"
    FAILED = "failed"


@dataclass
class JournalEntry:
    key: Tuple[str, int]
    op: int
    result: bool
    state: EntryState
    payload: Any = None
    in_progress: bool = False


class Volume:
    """Block device with explicit durability boundaries and fault injection.

    ``flush_pending`` returns True while a write/trim has been applied but no
    flush has since acknowledged its durability, mirroring a write-back cache.
    """

    def __init__(
        self,
        size: int,
        block_size: int = 4096,
        simulated_op_latency: float = 0.0,
    ):
        if size <= 0 or size % block_size != 0:
            raise ValueError("size must be a positive multiple of block_size")
        self.size = size
        self.block_size = block_size
        # Optional per-operation delay modelling real media latency, so
        # throughput/P99 gates measure meaningful numbers instead of noise.
        self.simulated_op_latency = simulated_op_latency
        self._blocks: Dict[int, bytes] = {}
        self._lock = threading.RLock()
        self._dirty = False
        # Observed state, useful for test assertions.
        self.flushes = 0
        self.writes = 0
        self.trims = 0
        # Fault injection: callables raising on the next matching operation.
        self._fault: Optional[Callable[[], Exception]] = None
        self._undecided_flush_fault = False
        self._undecided_write_fault = False

    def check_range(self, offset: int, length: int) -> None:
        """Reject offsets/lengths that do not fit this volume's geometry."""
        if (
            offset < 0
            or length < 0
            or offset % self.block_size != 0
            or length % self.block_size != 0
            or offset + length > self.size
        ):
            raise OffsetOutOfRange(
                f"offset={offset} length={length} exceeds size={self.size}"
            )

    def read(self, offset: int, length: int) -> bytes:
        with self._lock:
            self.check_range(offset, length)
            parts = []
            for block in range(offset, offset + length, self.block_size):
                parts.append(self._blocks.get(block, b"\x00" * self.block_size))
            return b"".join(parts)

    def write(self, offset: int, data: bytes) -> None:
        with self._lock:
            self.check_range(offset, len(data))
            if self._undecided_write_fault:
                self._undecided_write_fault = False
                # The data may or may not have reached media: leave state
                # untouched and let the journal keep the entry PENDING.
                raise RequestUndecided("write durability unknown")
            fault = self._fault
            if fault is not None:
                self._fault = None
                raise fault()
            if self.simulated_op_latency:
                time.sleep(self.simulated_op_latency)
            for index, block in enumerate(range(offset, offset + len(data), self.block_size)):
                start = index * self.block_size
                self._blocks[block] = data[start : start + self.block_size]
            self._dirty = True
            self.writes += 1

    def trim(self, offset: int, length: int) -> None:
        with self._lock:
            self.check_range(offset, length)
            for block in range(offset, offset + length, self.block_size):
                self._blocks.pop(block, None)
            self._dirty = True
            self.trims += 1

    def flush(self) -> None:
        with self._lock:
            if self._undecided_flush_fault:
                self._undecided_flush_fault = False
                # Model the incident precisely: the flush reaches durable
                # media (dirty state clears) but the reply is lost, so the
                # outcome is genuinely undecided from the client's view.
                self._dirty = False
                self.flushes += 1
                raise RequestUndecided("flush reached media, reply lost")
            fault = self._fault
            if fault is not None:
                self._fault = None
                raise fault()
            if self.simulated_op_latency:
                time.sleep(self.simulated_op_latency)
            self._dirty = False
            self.flushes += 1

    def flush_pending(self) -> bool:
        with self._lock:
            return self._dirty

    # --- fault injection helpers ---------------------------------------

    def inject_hard_fault(self, error: Exception) -> None:
        """Next mutating op raises ``error``; no state change is made."""
        self._fault = lambda: error

    def inject_undecided_flush(self) -> None:
        """Next flush may have persisted, but the client never learns."""
        self._undecided_flush_fault = True

    def inject_undecided_write(self) -> None:
        """Next write has unknown durability and stays unapplied."""
        self._undecided_write_fault = True


class DurableJournal:
    """Bounded, thread-safe idempotency journal for one export identity.

    The journal outlives individual device generations (it is shared durable
    state), so a flush that completed on the old service but whose reply was
    lost resolves as completed when retried on the new service.

    Entries are keyed by ``(client_id, request_id)``: each client owns its own
    request-id sequence, which makes replay safe across reconnects and
    upgrades. Requests are additionally fenced and range-checked by the
    server before reaching the journal, so old-generation offsets can never
    be replayed onto a new device.
    """

    def __init__(self, max_entries: int):
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self.max_entries = max_entries
        self._entries: Dict[Tuple[str, int], JournalEntry] = {}
        self._order: list[Tuple[str, int]] = []
        self._lock = threading.RLock()
        # One condition per in-flight key; waiters are always notified when
        # the entry reaches a terminal state or is evicted.
        self._conditions: Dict[Tuple[str, int], threading.Condition] = {}

    def lookup(self, key: Tuple[str, int]) -> Optional[JournalEntry]:
        with self._lock:
            return self._entries.get(key)

    def get_condition(self, key: Tuple[str, int]) -> threading.Condition:
        with self._lock:
            condition = self._conditions.get(key)
            if condition is None:
                condition = threading.Condition(self._lock)
                self._conditions[key] = condition
            return condition

    def create_pending(
        self, key: Tuple[str, int], op: int, payload: Any
    ) -> JournalEntry:
        """Reserve a new PENDING entry, evicting finished entries if full."""
        with self._lock:
            entry = JournalEntry(
                key=key, op=op, result=False,
                state=EntryState.PENDING, payload=payload,
            )
            self._entries[key] = entry
            self._order.append(key)
            self._evict_locked()
            return entry

    def complete(self, key: Tuple[str, int], result: bool) -> None:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                # The entry could only be missing if it was evicted while
                # PENDING, which never happens (see _evict_locked).
                raise KeyError(key)
            entry.result = result
            entry.state = EntryState.DONE if result else EntryState.FAILED
            condition = self._conditions.get(key)
            self._evict_locked()
            # Notify after eviction bookkeeping; if the entry was evicted the
            # condition went with it and no waiters can remain.
            if condition is not None and key in self._conditions:
                condition.notify_all()

    def _evict_locked(self) -> None:
        """Enforce the entry bound.

        Only finished (DONE/FAILED) entries are evicted, in FIFO order.
        PENDING entries are never removed: their exact-once outcome must remain
        resolvable for any concurrent or retried waiter.
        """
        while len(self._order) > self.max_entries:
            for index, key in enumerate(self._order):
                state = self._entries[key].state
                if state is not EntryState.PENDING:
                    self._order.pop(index)
                    self._entries.pop(key, None)
                    condition = self._conditions.pop(key, None)
                    if condition is not None:
                        condition.notify_all()
                    break
            else:
                # Only PENDING entries remain: their count is bounded by the
                # inflight limit, so this is reached only under misconfiguration.
                raise LimitExceeded(
                    f"journal full of {len(self._order)} in-flight entries"
                )

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def pending_count(self) -> int:
        with self._lock:
            return sum(
                1 for e in self._entries.values()
                if e.state is EntryState.PENDING
            )

    def execute(
        self,
        client_id: str,
        request_id: int,
        op: int,
        payload: Any,
        apply: Callable[[Any], None],
        durable_on_undecided: bool = False,
    ) -> bool:
        """Run a mutating request exactly once, with coalesced retries.

        ``apply`` performs the actual volume mutation and must raise on
        failure. The first caller drives the request; concurrent or retried
        callers with the same key block until the outcome is known and receive
        the same result. A RequestUndecided outcome leaves the entry PENDING,
        so the next retry re-drives it rather than inventing a success.
        """
        key = (client_id, request_id)
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                entry = self.create_pending(key, op, payload)
                owner = True
            elif entry.state is EntryState.PENDING:
                owner = not entry.in_progress
                condition = self.get_condition(key)
            else:
                # DONE or hard-FAILED: replay returns the recorded verdict
                # without touching the volume a second time.
                return entry.result

        if not owner:
            with condition:
                condition.wait_for(
                    lambda: key not in self._entries
                    or self._entries[key].state is not EntryState.PENDING
                )
            with self._lock:
                finished = self._entries.get(key)
            if finished is None or finished.state is EntryState.PENDING:
                raise RequestUndecided("request still in flight")
            return finished.result

        entry.in_progress = True
        try:
            apply(payload)
        except RequestUndecided:
            entry.in_progress = False
            with self._lock:
                if durable_on_undecided:
                    # The media operation itself completed (e.g. a flush
                    # reached durable storage); only the reply was lost.
                    # Record the success so a retry resolves to the same
                    # verdict without re-applying, while the current caller
                    # still observes "undecided".
                    self.complete(key, True)
                self.get_condition(key).notify_all()
            raise
        except Exception:
            entry.in_progress = False
            with self._lock:
                self.complete(key, False)
            return False
        with self._lock:
            self.complete(key, True)
        return True
