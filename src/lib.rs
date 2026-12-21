//! attos-simulator — seeded deterministic discrete-event simulation engine.
//!
//! This crate mirrors the host-only reference semantics of
//! `reference/event_queue.py` in Rust, with zero external dependencies:
//!
//!  - events are ordered by `(tick, admission sequence)`;
//!  - a tick strictly before the queue clock is **rejected**, not clamped;
//!  - the admission sequence space is finite: exhaustion **rejects** further
//!    admissions rather than wrapping;
//!  - an empty queue makes no progress: dispatching from an empty queue
//!    leaves the clock untouched;
//!  - replaying a recorded action script and comparing the trace is the
//!    determinism check: a mismatch is a failure.
//!
//! This is a host-side model of the engine, not the production runtime;
//! see `docs/DES-ENGINE.md` for the contract and its honest scope.

use std::cmp::{Ord, Ordering, Reverse};
use std::collections::BinaryHeap;
use std::error::Error;
use std::fmt;

/// A single admitted event: the tick it is scheduled for plus its
/// admission sequence number (unique within one queue, monotonically
/// increasing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Event {
    pub tick: u64,
    pub seq: u64,
}

impl Event {
    /// Total order key: `(tick, admission sequence)`.
    fn key(&self) -> (u64, u64) {
        (self.tick, self.seq)
    }
}

impl Ord for Event {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key().cmp(&other.key())
    }
}

impl PartialOrd for Event {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Errors from [`EventQueue::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueError {
    /// The admission limit must be a non-negative integer.
    InvalidLimit { limit: i64 },
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueueError::InvalidLimit { limit } => {
                write!(f, "invalid admission limit: {limit}")
            }
        }
    }
}

impl Error for QueueError {}

/// Errors from [`EventQueue::admit`]. Reject, never wrap or clamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmitError {
    /// The tick is strictly before the queue clock.
    PastTick { tick: u64, now: u64 },
    /// The admission sequence space is exhausted.
    LimitExhausted { limit: u64 },
}

impl fmt::Display for AdmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AdmitError::PastTick { tick, now } => {
                write!(f, "past tick {tick} before now {now}")
            }
            AdmitError::LimitExhausted { limit } => {
                write!(f, "admission limit exhausted: {limit}")
            }
        }
    }
}

impl Error for AdmitError {}

/// A driver action in a replay script.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Admit an event scheduled at `tick`.
    Admit(u64),
    /// Dispatch the earliest pending event, if any.
    Dispatch,
}

/// The full result of running a script: the dispatch trace (one entry per
/// dispatch, `None` when the queue was empty) and the final clock value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replay {
    pub trace: Vec<Option<Event>>,
    pub now: u64,
}

/// Failure detail when a replayed script does not reproduce its receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayMismatch {
    pub expected: Replay,
    pub actual: Replay,
}

impl fmt::Display for ReplayMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "replay mismatch: expected trace {:?} now {}, got trace {:?} now {}",
            self.expected.trace, self.expected.now, self.actual.trace, self.actual.now
        )
    }
}

impl Error for ReplayMismatch {}

/// Deterministic discrete-event queue: a `BinaryHeap` keyed by
/// `(tick, admission sequence)`, with a monotonic clock and a finite,
/// non-wrapping admission sequence space.
///
/// Mirrors `reference/event_queue.py` (`EventQueue`) exactly:
/// `admit` validates the tick first, then the limit; `dispatch` sets
/// the clock to the popped event's tick; an empty dispatch is `None`.
#[derive(Debug, Clone)]
pub struct EventQueue {
    now: u64,
    next: u64,
    limit: u64,
    queue: BinaryHeap<Reverse<Event>>,
}

impl EventQueue {
    /// Create a queue with the given admission limit. `max_events < 0` is
    /// rejected; `0` is a valid limit whose first admission fails with
    /// [`AdmitError::LimitExhausted`].
    pub fn new(max_events: i64) -> Result<Self, QueueError> {
        if max_events < 0 {
            return Err(QueueError::InvalidLimit { limit: max_events });
        }
        Ok(Self {
            now: 0,
            next: 0,
            limit: max_events as u64,
            queue: BinaryHeap::new(),
        })
    }

    /// Current simulation clock.
    pub fn now(&self) -> u64 {
        self.now
    }

    /// Number of admitted-but-undispatched events.
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// Whether the queue is empty (dispatching would make no progress).
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// The configured admission limit.
    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// Sequence numbers already consumed (admissions performed).
    pub fn admitted(&self) -> u64 {
        self.next
    }

    /// Admit an event at `tick`.
    ///
    /// Fails with [`AdmitError::PastTick`] when `tick < now` (reject, not
    /// clamp) and with [`AdmitError::LimitExhausted`] when the admission
    /// sequence space is used up (reject, not wrap). On success returns
    /// the admitted [`Event`].
    pub fn admit(&mut self, tick: u64) -> Result<Event, AdmitError> {
        if tick < self.now {
            return Err(AdmitError::PastTick {
                tick,
                now: self.now,
            });
        }
        if self.next >= self.limit {
            return Err(AdmitError::LimitExhausted { limit: self.limit });
        }
        let event = Event {
            tick,
            seq: self.next,
        };
        self.queue.push(Reverse(event));
        self.next += 1;
        Ok(event)
    }

    /// Dispatch the earliest pending event, advancing the clock to its
    /// tick. Returns `None` when the queue is empty — an empty dispatch
    /// is not progress and leaves `now` untouched.
    pub fn dispatch(&mut self) -> Option<Event> {
        match self.queue.pop() {
            Some(Reverse(event)) => {
                self.now = event.tick;
                Some(event)
            }
            None => None,
        }
    }
}

/// Run an action script against a fresh queue and return the full receipt
/// (trace plus final clock). Invalid limits propagate as
/// [`QueueError`]; a past tick or exhausted sequence space aborts the run
/// with [`AdmitError`], matching the reference's fail-fast behaviour.
pub fn run(actions: &[Action], max_events: i64) -> Result<Replay, RunError> {
    let mut queue = EventQueue::new(max_events)?;
    let mut trace: Vec<Option<Event>> = Vec::new();
    for action in actions {
        match action {
            Action::Admit(tick) => {
                queue.admit(*tick)?;
            }
            Action::Dispatch => {
                trace.push(queue.dispatch());
            }
        }
    }
    Ok(Replay {
        trace,
        now: queue.now(),
    })
}

/// Either failure mode of [`run`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunError {
    Queue(QueueError),
    Admit(AdmitError),
}

impl From<QueueError> for RunError {
    fn from(e: QueueError) -> Self {
        RunError::Queue(e)
    }
}

impl From<AdmitError> for RunError {
    fn from(e: AdmitError) -> Self {
        RunError::Admit(e)
    }
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RunError::Queue(e) => write!(f, "{e}"),
            RunError::Admit(e) => write!(f, "{e}"),
        }
    }
}

impl Error for RunError {}

/// Failure of [`verify_replay`]: either the script itself failed to run
/// (bad limit, past tick, exhausted sequence space) or it ran but did not
/// reproduce the expected receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifyError {
    Run(RunError),
    Mismatch(ReplayMismatch),
}

impl fmt::Display for VerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            VerifyError::Run(e) => write!(f, "{e}"),
            VerifyError::Mismatch(e) => write!(f, "{e}"),
        }
    }
}

impl Error for VerifyError {}

/// Verify that `actions` reproduces `expected`. A mismatch — in the trace,
/// in the final clock, or both — is a failure carrying both receipts.
pub fn verify_replay(
    actions: &[Action],
    expected: &Replay,
    max_events: i64,
) -> Result<Replay, VerifyError> {
    let actual = run(actions, max_events).map_err(VerifyError::Run)?;
    if &actual == expected {
        Ok(actual)
    } else {
        Err(VerifyError::Mismatch(ReplayMismatch {
            expected: expected.clone(),
            actual,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(tick: u64, seq: u64) -> Event {
        Event { tick, seq }
    }

    #[test]
    fn dispatch_order_is_tick_then_admission_seq() {
        // Mirrors reference test_order: admits (2, 1, 1, 0).
        let mut q = EventQueue::new(65_536).unwrap();
        q.admit(2).unwrap();
        q.admit(1).unwrap();
        q.admit(1).unwrap();
        q.admit(0).unwrap();
        let mut got = Vec::new();
        for _ in 0..5 {
            got.push(q.dispatch());
        }
        assert_eq!(
            got,
            vec![Some(ev(0, 3)), Some(ev(1, 1)), Some(ev(1, 2)), Some(ev(2, 0)), None]
        );
        assert_eq!(q.now(), 2);
    }

    #[test]
    fn past_tick_is_rejected_not_clamped() {
        // Limit 2 so the final equal-to-now admission is not confused with
        // sequence-space exhaustion (which the next test covers).
        let mut q = EventQueue::new(2).unwrap();
        q.admit(2).unwrap();
        q.dispatch().unwrap();
        assert_eq!(q.admit(1), Err(AdmitError::PastTick { tick: 1, now: 2 }));
        assert_eq!(q.admit(0), Err(AdmitError::PastTick { tick: 0, now: 2 }));
        // Equal-to-now is allowed.
        assert_eq!(q.admit(2), Ok(ev(2, 1)));
    }

    #[test]
    fn admission_limit_exhaustion_rejects_not_wraps() {
        let mut q = EventQueue::new(1).unwrap();
        q.admit(2).unwrap();
        q.dispatch().unwrap();
        assert_eq!(
            q.admit(2),
            Err(AdmitError::LimitExhausted { limit: 1 }),
            "sequence space must reject, not wrap to 0"
        );
        assert_eq!(q.dispatch(), None, "empty dispatch is not progress");
        assert_eq!(q.now(), 2, "clock unchanged after empty dispatch");
    }

    #[test]
    fn zero_limit_queue_admits_nothing() {
        let mut q = EventQueue::new(0).unwrap();
        assert_eq!(q.admit(0), Err(AdmitError::LimitExhausted { limit: 0 }));
        assert_eq!(q.dispatch(), None);
    }

    #[test]
    fn negative_limit_is_invalid() {
        let err = EventQueue::new(-1).unwrap_err();
        assert_eq!(err, QueueError::InvalidLimit { limit: -1 });
    }

    #[test]
    fn replay_match_and_mismatch() {
        // Mirrors reference test_replay.
        let actions = vec![
            Action::Admit(1),
            Action::Admit(0),
            Action::Dispatch,
            Action::Dispatch,
        ];
        // Dispatches pop (0,1) then (1,0); admits themselves leave no
        // trace entries — the trace records dispatch results only.
        let receipt = Replay {
            trace: vec![Some(ev(0, 1)), Some(ev(1, 0))],
            now: 1,
        };
        assert_eq!(run(&actions, 65_536).unwrap(), receipt);
        assert!(verify_replay(&actions, &receipt, 65_536).is_ok());

        // Wrong final clock is a mismatch.
        let wrong_now = Replay { now: 2, ..receipt.clone() };
        assert!(verify_replay(&actions, &wrong_now, 65_536).is_err());

        // Reversed script is a mismatch (admission order differs).
        let mut reversed = actions.clone();
        reversed.reverse();
        assert!(verify_replay(&reversed, &receipt, 65_536).is_err());
    }

    #[test]
    fn empty_queue_and_same_tick_ordering() {
        // Mirrors reference test_empty_and_same_tick.
        let mut q = EventQueue::new(65_536).unwrap();
        assert_eq!(q.dispatch(), None);
        q.admit(3).unwrap();
        q.admit(3).unwrap();
        assert_eq!(q.dispatch(), Some(ev(3, 0)));
        q.admit(3).unwrap();
        assert_eq!(q.dispatch(), Some(ev(3, 1)));
        assert_eq!(q.dispatch(), Some(ev(3, 2)));
        assert_eq!(q.dispatch(), None);
        assert_eq!(q.now(), 3);
    }

    #[test]
    fn run_propagates_admit_errors() {
        // The clock only moves on dispatch, so the past tick must be
        // admitted-and-dispatched before a later past-tick admission fails.
        let actions = vec![Action::Admit(5), Action::Dispatch, Action::Admit(1)];
        assert_eq!(
            run(&actions, 65_536),
            Err(RunError::Admit(AdmitError::PastTick { tick: 1, now: 5 })),
        );
        let bad = vec![Action::Dispatch];
        assert_eq!(run(&bad, -3), Err(RunError::Queue(QueueError::InvalidLimit { limit: -3 })));
    }

    #[test]
    fn seq_numbers_are_unique_and_increasing() {
        let mut q = EventQueue::new(16).unwrap();
        let mut seen = Vec::new();
        for tick in [9u64, 4, 7, 1, 8] {
            let e = q.admit(tick).unwrap();
            seen.push(e);
        }
        let seqs: Vec<u64> = seen.iter().map(|e| e.seq).collect();
        assert_eq!(seqs, vec![0, 1, 2, 3, 4]);
        assert_eq!(q.admitted(), 5);
    }
}