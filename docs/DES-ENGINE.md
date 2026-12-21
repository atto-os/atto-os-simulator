# DES engine

`attos-simulator` implements a deterministic discrete-event simulation engine
for the Atto OS host models. It mirrors the semantics of the merged Python
reference in `reference/event_queue.py`, and every rule below is covered by a
test (unit tests in `src/lib.rs`, integration tests in `tests/integration.rs`).

## The queue

`EventQueue` is a `BinaryHeap` keyed by `(tick, admission sequence)`:

- **tick** — the simulation time at which the event fires. Monotonic across
  dispatches: the clock (`now`) only ever moves to a dispatched event's tick.
- **admission sequence** — a finite, non-wrapping counter assigned in
  admission order. It breaks ties at equal ticks so that two events admitted
  at the same tick dispatch in the order they were admitted (FIFO within a
  tick), and it makes the whole engine replayable: the trace is a function of
  the script alone, never of heap internals.

The queue is constructed with an admission limit (`EventQueue::new(limit)`),
a negative limit is rejected at construction (`QueueError::InvalidLimit`).

## Admit / dispatch semantics

`admit(tick)` either reserves the next sequence number and returns the
admitted `Event`, or fails — it never repairs a bad input:

| condition | result |
| --- | --- |
| `tick < now` | `AdmitError::PastTick` (rejected, not clamped to `now`) |
| sequence space exhausted | `AdmitError::LimitExhausted` (rejected, not wrapped) |
| otherwise | `Ok(Event { tick, seq })` with the next seq |

`dispatch()` pops the minimum `(tick, seq)` event, sets `now` to its tick and
returns it; on an empty queue it returns `None` and the clock does not move.
A past tick relative to a moved clock is still rejected by `admit`.

## Scripts and receipts

A script is a `Vec<Action>` (`Action::Admit(tick)` / `Action::Dispatch`)
executed in order. `run(script, max_events)` returns a `Replay` receipt:

```text
Replay { trace: Vec<Option<Event>>, now: u64 }
```

The trace records one entry per `Dispatch` (the popped event, or `None` when
the queue was empty); admissions leave no trace entries. `verify_replay`
re-runs the script on a fresh queue and compares receipts; a divergence is
reported as `VerifyError::Mismatch(ReplayMismatch { expected, actual })`, and
a script that trips an admit error is `VerifyError::Run(RunError::…)`.

## Determinism guarantee

Given the same script, two fresh queues produce identical receipts — same
trace, same final clock. This is what makes the simulator usable as a host
model for the actor runtime: an executor schedule driven through this queue
is reproducible across runs and machines, so a mismatch always means a real
semantic difference, never scheduler noise.

## Conventions

- Reject, do not wrap: past ticks and exhausted sequence spaces fail loudly.
- Model checks are not implementation proofs: a green replay proves the model
  is self-consistent, not that the runtime matches it.
- A pass claim requires a nonzero number of executed tests.