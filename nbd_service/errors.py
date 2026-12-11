"""Error hierarchy for the NBD export service.

Every failure is explicit: the service never converts a failed or undecided
request into a successful reply.
"""


class NbdError(Exception):
    """Base class for all service-level errors."""

    code = "NBD_ERROR"


class UnknownExport(NbdError):
    """The named export does not exist on this server."""

    code = "UNKNOWN_EXPORT"


class StaleGeneration(NbdError):
    """The request belongs to an outdated device generation.

    Raised when a connection/handle created before a rollover is used against
    the current generation. The request is rejected without touching the new
    export, so an old connection can never read, write, flush, trim or
    disconnect the export currently served to other clients.
    """

    code = "FENCED"


class ConnectionClosed(NbdError):
    """The connection has already been closed."""

    code = "CLOSED"


class OffsetOutOfRange(NbdError):
    """Offset/length exceeds the size of the generation the handle belongs to."""

    code = "RANGE"


class RequestUndecided(NbdError):
    """The outcome of a request is unknown (e.g. reply lost after durability).

    This is *not* a success. The caller must retry with the same request id;
    the durable journal then deduplicates and resolves the request exactly once.
    """

    code = "UNDECIDED"


class LimitExceeded(NbdError):
    """A bounded resource (exports/connections/inflight/journal) is full."""

    code = "LIMIT"
