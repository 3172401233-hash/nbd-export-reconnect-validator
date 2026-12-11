"""Device generations and connection handles.

An ``ExportGeneration`` is the single authoritative unit for one export at one
generation. A rolling upgrade creates a new generation (new volume, possibly a
new size and a new tenant) and atomically deactivates the previous one.

Every connection belongs to exactly one generation. After deactivation every
request on an old generation fails with StaleGeneration before any volume
access, which is what prevents:

* old-offset writes (sized against the old device) reaching the new export;
* old flush/trim requests mutating the new device;
* a stale disconnect tearing down the new client's export.
"""

import itertools
import threading
from dataclasses import dataclass
from typing import Dict

from nbd_service.errors import (
    ConnectionClosed,
    LimitExceeded,
    StaleGeneration,
)
from nbd_service.protocol import Limits
from nbd_service.storage import DurableJournal, Volume


@dataclass(frozen=True)
class ConnectionToken:
    """Opaque per-connection handle returned by ``connect``.

    The token pins both the export name and the generation it was issued for,
    plus a unique connection id. Tokens are immutable values held by clients;
    the server never needs unbounded bookkeeping to validate them.
    """

    connection_id: int
    client_id: str
    export_name: str
    generation_id: int


class ExportGeneration:
    """One generation of one export, with bounded per-generation state."""

    def __init__(
        self,
        export_name: str,
        generation_id: int,
        volume: Volume,
        journal: DurableJournal,
        limits: Limits,
    ):
        self.export_name = export_name
        self.generation_id = generation_id
        self.volume = volume
        self.journal = journal
        self.limits = limits

        self._lock = threading.RLock()
        self._active = True
        self._connections: Dict[int, ConnectionToken] = {}
        self._conn_ids = itertools.count(1)
        self._conn_slots = threading.BoundedSemaphore(
            limits.max_connections_per_generation
        )
        self._inflight_slots = threading.BoundedSemaphore(
            limits.max_inflight_per_generation
        )
        self._flush_slots = threading.BoundedSemaphore(
            limits.max_flush_waiters_per_generation
        )

    # --- generation lifecycle ------------------------------------------

    @property
    def active(self) -> bool:
        return self._active

    def deactivate(self) -> None:
        """Mark the generation stale and drop all of its connections.

        Held connection slots are released here so the count stays bounded even
        if a vanished client never sends an explicit disconnect.
        """
        with self._lock:
            if not self._active:
                return
            self._active = False
            count = len(self._connections)
            self._connections.clear()
        for _ in range(count):
            self._conn_slots.release()

    # --- connection management -----------------------------------------

    def connect(self, client_id: str) -> ConnectionToken:
        with self._lock:
            self._require_active()
            if not self._conn_slots.acquire(timeout=self.limits.slot_acquire_timeout):
                raise LimitExceeded("connection limit reached")
            token = ConnectionToken(
                connection_id=next(self._conn_ids),
                client_id=client_id,
                export_name=self.export_name,
                generation_id=self.generation_id,
            )
            self._connections[token.connection_id] = token
            return token

    def validate(self, token: ConnectionToken) -> None:
        """Fence check: rejects closed connections and stale generations.

        This runs before any offset validation or I/O, so a request from an
        old connection can never observe or modify the new generation.
        """
        with self._lock:
            if not self._active:
                raise StaleGeneration(
                    f"generation {self.generation_id} for export "
                    f"{self.export_name!r} was replaced"
                )
            if token.connection_id not in self._connections:
                raise ConnectionClosed("connection is closed")

    def disconnect(self, token: ConnectionToken) -> None:
        with self._lock:
            self._require_active()
            if token.connection_id not in self._connections:
                raise ConnectionClosed("connection already closed")
            del self._connections[token.connection_id]
        self._conn_slots.release()

    def connection_count(self) -> int:
        with self._lock:
            return len(self._connections)

    # --- bounded I/O slots ---------------------------------------------

    def acquire_inflight(self) -> None:
        if not self._inflight_slots.acquire(timeout=self.limits.slot_acquire_timeout):
            raise LimitExceeded("inflight I/O limit reached")

    def release_inflight(self) -> None:
        self._inflight_slots.release()

    def acquire_flush(self) -> None:
        if not self._flush_slots.acquire(timeout=self.limits.slot_acquire_timeout):
            raise LimitExceeded("flush waiter limit reached")

    def release_flush(self) -> None:
        self._flush_slots.release()

    def _require_active(self) -> None:
        if not self._active:
            raise StaleGeneration(
                f"generation {self.generation_id} for export "
                f"{self.export_name!r} was replaced"
            )

    def __repr__(self) -> str:
        return (
            f"ExportGeneration(export={self.export_name!r}, "
            f"generation={self.generation_id}, active={self._active}, "
            f"size={self.volume.size})"
        )
