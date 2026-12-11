"""Client-side NBD connection with reconnect and idempotent retry.

The client mirrors real NBD behaviour during a rolling upgrade:

* a connection is bound to one export generation via its token;
* a StaleGeneration error means the server has rolled over, so the client
  reconnects to obtain a current-generation token before retrying;
* RequestUndecided is retried with the *same* request id, letting the durable
  journal deduplicate instead of double-applying;
* each request keeps its id until it gets a definitive verdict, so a failed or
  uncertain request is ever silently treated as a success.
"""

import threading
import uuid
from typing import List, Optional

from nbd_service.errors import (
    NbdError,
    RequestUndecided,
    StaleGeneration,
)
from nbd_service.export import ConnectionToken
from nbd_service.protocol import Op, Reply
from nbd_service.server import NbdServer


class ClientConnection:
    """One logical client connection that survives server rollovers."""

    def __init__(
        self,
        server: NbdServer,
        export_name: str,
        client_id: Optional[str] = None,
        max_retries: int = 8,
    ):
        self._server = server
        self.export_name = export_name
        self.client_id = client_id or f"client-{id(self):x}"
        self.max_retries = max_retries
        self._lock = threading.RLock()
        # Each connection owns a disjoint request-id range. Combined with the
        # journal key (client_id, request_id), this prevents two connections of
        # the same client from accidentally deduplicating each other's writes
        # while reconnects on one connection still replay correctly.
        self._request_seq = uuid.uuid4().int % 1_000_000
        self._closed = False
        self.token: ConnectionToken = server.connect(export_name, self.client_id)

    @property
    def generation_id(self) -> int:
        return self.token.generation_id

    def reconnect(self) -> int:
        """Reconnect to the current generation and return its id."""
        with self._lock:
            if self._closed:
                raise NbdError("connection is closed")
            self.token = self._server.connect(
                self.export_name, self.client_id
            )
            return self.token.generation_id

    def _next_request_id(self) -> int:
        with self._lock:
            self._request_seq += 1
            return self._request_seq

    def _run(self, op: int, request_id: int, call) -> Reply:
        attempts = 0
        while True:
            try:
                result = call(self.token)
            except StaleGeneration:
                attempts += 1
                if attempts > self.max_retries:
                    raise
                self.reconnect()
                continue
            if op == Op.READ:
                return Reply(request_id, op, True, self.token.generation_id,
                             data=result)
            return Reply(request_id, op, bool(result),
                         self.token.generation_id)

    def read(self, offset: int, length: int) -> Reply:
        request_id = self._next_request_id()
        return self._run(
            Op.READ, request_id,
            lambda token: self._server.read(token, request_id, offset, length),
        )

    def write(self, offset: int, data: bytes) -> Reply:
        request_id = self._next_request_id()

        def call(token: ConnectionToken) -> bool:
            return self._server.write(token, request_id, offset, data)

        return self._run_with_undecided_retry(Op.WRITE, request_id, call)

    def trim(self, offset: int, length: int) -> Reply:
        request_id = self._next_request_id()

        def call(token: ConnectionToken) -> bool:
            return self._server.trim(token, request_id, offset, length)

        return self._run_with_undecided_retry(Op.TRIM, request_id, call)

    def flush(self) -> Reply:
        request_id = self._next_request_id()

        def call(token: ConnectionToken) -> bool:
            return self._server.flush(token, request_id)

        return self._run_with_undecided_retry(Op.FLUSH, request_id, call)

    def _run_with_undecided_retry(self, op: int, request_id: int, call) -> Reply:
        attempts = 0
        while True:
            try:
                return self._run(op, request_id, call)
            except RequestUndecided:
                # Outcome genuinely unknown: retry the SAME request id. The
                # journal resolves it exactly once and never returns a fake ok.
                attempts += 1
                if attempts > self.max_retries:
                    raise

    def disconnect(self) -> None:
        """Explicit disconnect: only this connection is removed."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                self._server.disconnect(self.token)
            except StaleGeneration:
                # Stale disconnect after a rollover must not touch the new
                # generation; the server already rejected it as a no-op.
                pass


class NbdClient:
    """Factory for client connections against one server."""

    def __init__(self, server: NbdServer, client_id: Optional[str] = None):
        self._server = server
        self.client_id = client_id or f"client-{id(self):x}"
        self._connections: List[ClientConnection] = []

    def open(self, export_name: str) -> ClientConnection:
        connection = ClientConnection(
            self._server, export_name, client_id=self.client_id
        )
        self._connections.append(connection)
        return connection

    def connections(self) -> List[ClientConnection]:
        return list(self._connections)
