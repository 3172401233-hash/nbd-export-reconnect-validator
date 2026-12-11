"""NBD server: export registry, rolling upgrades and request dispatch.

Invariants enforced here:

1. Every export and every connection belongs to exactly one valid generation.
   ``rollover`` atomically deactivates the old generation and publishes a new
   one; any request carrying an old token is fenced with StaleGeneration before
   it can reach the new volume.
2. Mutating requests (write/trim/flush) go through the durable journal keyed
   by (client_id, request_id), so acknowledged successes survive upgrades and
   retries are applied at most once; undecided requests surface as errors and
   are never answered with success.
3. All server-held state is bounded: exports, per-generation connections and
   inflight/flush slots, and per-export journal entries.
"""

import threading
import uuid
from typing import Dict, Optional

from nbd_service.errors import (
    LimitExceeded,
    StaleGeneration,
    UnknownExport,
)
from nbd_service.export import ConnectionToken, ExportGeneration
from nbd_service.protocol import Limits, Op
from nbd_service.storage import DurableJournal, Volume


class NbdServer:
    """In-process model of a cluster of NBD service instances."""

    def __init__(self, limits: Optional[Limits] = None):
        self.limits = limits or Limits()
        self._lock = threading.RLock()
        # name -> current generation. Replaced generations are intentionally
        # not retained here; old tokens keep only weak client-side references.
        self._generations: Dict[str, ExportGeneration] = {}
        self._export_slots = threading.BoundedSemaphore(self.limits.max_exports)
        self.rollover_count = 0

    # --- export lifecycle ----------------------------------------------

    def create_export(
        self,
        name: str,
        size: int,
        volume: Optional[Volume] = None,
        block_size: int = 4096,
    ) -> int:
        """Create an export at generation 0 and return its generation id."""
        with self._lock:
            if name in self._generations:
                raise ValueError(f"export {name!r} already exists")
            if not self._export_slots.acquire(blocking=False):
                raise LimitExceeded("export limit reached")
            volume = volume or Volume(size, block_size)
            block_size = volume.block_size
            journal = DurableJournal(self.limits.max_journal_entries_per_export)
            generation = ExportGeneration(name, 0, volume, journal, self.limits)
            self._generations[name] = generation
            return 0

    def get_generation(self, export_name: str) -> ExportGeneration:
        with self._lock:
            generation = self._generations.get(export_name)
            if generation is None:
                raise UnknownExport(f"no export named {export_name!r}")
            return generation

    def current_generation_id(self, export_name: str) -> int:
        return self.get_generation(export_name).generation_id

    def export_exists(self, export_name: str) -> bool:
        with self._lock:
            return export_name in self._generations

    def rollover(
        self,
        export_name: str,
        new_size: int,
        new_volume: Optional[Volume] = None,
        block_size: int = 4096,
    ) -> int:
        """Rolling upgrade: replace the generation serving ``export_name``.

        The durable journal is carried over (it represents shared storage),
        while the volume is replaced. All old connections are dropped and the
        old generation is deactivated so every subsequent stale request is
        fenced. Returns the new generation id.
        """
        with self._lock:
            old = self.get_generation(export_name)
            old.deactivate()
            new_volume = new_volume or Volume(new_size, block_size)
            new_generation = ExportGeneration(
                export_name,
                old.generation_id + 1,
                new_volume,
                old.journal,
                self.limits,
            )
            self._generations[export_name] = new_generation
            self.rollover_count += 1
            return new_generation.generation_id

    def remove_export(self, export_name: str) -> None:
        """Admin operation: delete an export entirely.

        Client disconnect requests never reach this path; only explicit
        removal deletes the export and releases the export slot.
        """
        with self._lock:
            generation = self._generations.pop(export_name, None)
            if generation is None:
                raise UnknownExport(f"no export named {export_name!r}")
            generation.deactivate()
        self._export_slots.release()

    # --- connections ----------------------------------------------------

    def connect(
        self, export_name: str, client_id: Optional[str] = None
    ) -> ConnectionToken:
        generation = self.get_generation(export_name)
        return generation.connect(client_id or f"client-{uuid.uuid4().hex[:12]}")

    def _resolve(self, token: ConnectionToken) -> ExportGeneration:
        generation = self.get_generation(token.export_name)
        # If the token's generation id differs, validate() on the current
        # generation raises StaleGeneration regardless of connection state.
        if token.generation_id != generation.generation_id:
            raise StaleGeneration(
                f"token generation {token.generation_id} != current "
                f"{generation.generation_id} for export {token.export_name!r}"
            )
        generation.validate(token)
        return generation

    def disconnect(self, token: ConnectionToken) -> None:
        """Close one connection. A stale disconnect is a no-op error.

        Even when accepted, this removes only the calling connection; the
        export and every other (new-generation) client keep working.
        """
        try:
            generation = self._resolve(token)
        except StaleGeneration:
            # Old connection reconnecting late: nothing to tear down, and the
            # new export must be untouched.
            raise
        generation.disconnect(token)

    # --- I/O requests ---------------------------------------------------

    def read(
        self, token: ConnectionToken, request_id: int, offset: int, length: int
    ) -> bytes:
        generation = self._resolve(token)
        generation.acquire_inflight()
        try:
            # Range check against THIS generation's volume size, so old device
            # geometry can never be used against the new one.
            return generation.volume.read(offset, length)
        finally:
            generation.release_inflight()

    def write(
        self,
        token: ConnectionToken,
        request_id: int,
        offset: int,
        data: bytes,
    ) -> bool:
        generation = self._resolve(token)
        generation.acquire_inflight()
        try:
            # Validate geometry against THIS generation before consulting the
            # journal: a stale-offset replay must not be answered as success.
            generation.volume.check_range(offset, len(data))
            payload = (offset, data)

            def apply(work: tuple) -> None:
                target_offset, payload_data = work
                generation.volume.write(target_offset, payload_data)

            return generation.journal.execute(
                token.client_id, request_id, Op.WRITE, payload, apply
            )
        finally:
            generation.release_inflight()

    def trim(
        self,
        token: ConnectionToken,
        request_id: int,
        offset: int,
        length: int,
    ) -> bool:
        generation = self._resolve(token)
        generation.acquire_inflight()
        try:
            generation.volume.check_range(offset, length)

            def apply(work: tuple) -> None:
                target_offset, target_length = work
                generation.volume.trim(target_offset, target_length)

            return generation.journal.execute(
                token.client_id, request_id, Op.TRIM,
                (offset, length), apply,
            )
        finally:
            generation.release_inflight()

    def flush(self, token: ConnectionToken, request_id: int) -> bool:
        generation = self._resolve(token)
        generation.acquire_inflight()
        generation.acquire_flush()
        try:
            def apply(_: object) -> None:
                generation.volume.flush()

            return generation.journal.execute(
                token.client_id, request_id, Op.FLUSH, None, apply,
                durable_on_undecided=True,
            )
        finally:
            generation.release_flush()
            generation.release_inflight()

    # --- introspection --------------------------------------------------

    def connection_count(self, export_name: str) -> int:
        return self.get_generation(export_name).connection_count()

    def journal_size(self, export_name: str) -> int:
        return len(self.get_generation(export_name).journal)

    def volume(self, export_name: str) -> Volume:
        return self.get_generation(export_name).volume
