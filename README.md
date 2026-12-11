# nbd-export-reconnect-validator

Reference implementation and validation suite for safe rolling upgrades of an
NBD-style block export service. It models the failure in the task brief —
stale connections from an old device generation reaching a freshly upgraded
export — and proves the required invariants with tests.

## Problem model

During a rolling upgrade a client can lose its connection before a flush is
acknowledged, then reconnect several times to the updated export. Without
generation fencing:

* old-connection writes using the **old device size** are executed against the
  new export handle (cross-tenant corruption on handle reuse);
* a flush that already landed on the old service gets retried and either lost
  or double-applied;
* a stale `disconnect` from an old connection tears down the new client's
  export.

## Design

`nbd_service/`

* `export.py` — `ExportGeneration` and `ConnectionToken`. Each export has a
  monotonically increasing generation id; every connection belongs to exactly
  one generation. `rollover()` deactivates the old generation and drops all of
  its connections atomically. Every request runs `validate()` (the fence
  check) **before** range validation or any volume access, so a stale token is
  rejected with `StaleGeneration` and can never read, write, flush, trim or
  disconnect the new export.
* `storage.py` — `Volume` (block device with flush barriers and fault
  injection) and `DurableJournal` (bounded idempotency log keyed by
  `(client_id, request_id)`). Mutating requests execute exactly once; retries
  and concurrent duplicates coalesce onto the same outcome. `RequestUndecided`
  is an explicit error, never a fake success. An undecided **flush** that
  reached media records its success so a retry gets the same verdict without a
  second flush; an undecided **write** stays `PENDING` until re-driven.
* `server.py` — export registry, `rollover()`, request dispatch. Geometry is
  checked against the *current* generation's volume before the journal is
  consulted, so a cached success for an old offset can never be replayed onto
  a smaller or different-tenant device. `disconnect()` only removes the
  calling connection; export removal is a separate admin operation.
* `client.py` — reconnecting client. `StaleGeneration` triggers a reconnect to
  the current generation; `RequestUndecided` is retried with the **same**
  request id. Each connection owns a disjoint request-id range.
* `protocol.py` — operation codes, `Reply`, and `Limits`.
* `errors.py` — explicit error hierarchy (`StaleGeneration`,
  `RequestUndecided`, `OffsetOutOfRange`, `LimitExceeded`, ...).

### Bounded resources

All server-held state has a real ceiling enforced by semaphores or counters
(see `Limits`): export count, per-generation connections, in-flight I/O slots,
flush waiters, and journal entries. PENDING journal entries are never evicted;
finished entries are evicted FIFO once the bound is reached. Old generations
are not retained by the server after a rollover, and their connection slots
are released even if clients vanish without disconnecting.

## Requirements mapping

| Requirement | Where enforced | Test |
| --- | --- | --- |
| One valid generation per export/connection; old connections cannot I/O, flush, trim or disconnect the new export | `ExportGeneration.validate`, `NbdServer._resolve`, `rollover` | `test_fencing.py`, `test_boundary.py` |
| Acknowledged flush/write is never lost; retries apply at most once | `DurableJournal.execute` | `test_idempotency.py`, `test_durability.py` |
| Failed/undecided requests never reported as success | `RequestUndecided`, journal `PENDING`/`FAILED` states | `test_durability.py` |
| Device resize / handle reuse cannot redirect old offsets to a new tenant | fence check before range check; per-generation `Volume` geometry | `test_fencing.py`, `test_boundary.py` |
| Switch under 3 s; throughput ≥ 75 % of baseline; P99 growth ≤ 20 % | constant-time `rollover`; lock striping per export | `test_performance.py` |
| Bounded memory for exports, connections, in-flight I/O, flush waiters, journal | `Limits`, bounded semaphores, FIFO eviction | `test_bounded_memory.py` |
| Unaffected devices keep serving during an upgrade | per-export locking, independent generations | `test_concurrency.py`, `test_stress.py` |

## Running the tests

```bash
python3 -m venv .venv
.venv/bin/python -m pip install pytest
.venv/bin/python -m pytest tests/ -v
```

The suite contains 42 tests across fencing, durability, idempotency, memory
bounds, concurrency/stress, an end-to-end replay of the reported incident, and
the performance gates. The performance tests use an injectable simulated media
latency so the relative throughput/P99 measurements are stable on CI.
