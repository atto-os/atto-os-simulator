//! Integration tests for the public API of `attos-simulator`.
//!
//! These exercise the engine the way a host-side driver would: build a
//! script, run it, compare receipts, and check the deterministic contracts
//! (ordering, past-tick rejection, sequence-space rejection, empty-queue
//! no-progress, replay determinism).

use attos_simulator::{
    Action, AdmitError, Event, EventQueue, QueueError, Replay, RunError, VerifyError,
};

fn ev(tick: u64, seq: u64) -> Event {
    Event { tick, seq }
}

#[test]
fn simulated_three_actor_schedule_dispatches_in_contract_order() {
    // Three actors admit work at mixed ticks; dispatch must follow
    // (tick, admission sequence) regardless of admission order.
    let mut q = EventQueue::new(64).unwrap();
    q.admit(10).unwrap(); // seq 0
    q.admit(2).unwrap(); // seq 1
    q.admit(10).unwrap(); // seq 2
    q.admit(2).unwrap(); // seq 3

    let mut order = Vec::new();
    while let Some(e) = q.dispatch() {
        order.push(e);
    }
    assert_eq!(order, vec![ev(2, 1), ev(2, 3), ev(10, 0), ev(10, 2)]);
    assert_eq!(q.now(), 10);
    assert!(q.is_empty());
}

#[test]
fn dispatch_from_empty_queue_makes_no_progress() {
    let mut q = EventQueue::new(8).unwrap();
    assert_eq!(q.dispatch(), None);
    assert_eq!(q.now(), 0);
    q.admit(3).unwrap();
    q.dispatch().unwrap();
    assert_eq!(q.now(), 3);
    // Second dispatch on an empty queue: clock must not move.
    assert_eq!(q.dispatch(), None);
    assert_eq!(q.now(), 3);
    // And a past tick relative to the moved clock is still rejected.
    assert_eq!(q.admit(2), Err(AdmitError::PastTick { tick: 2, now: 3 }));
}

#[test]
fn sequence_space_exhaustion_rejects_rather_than_wraps() {
    let mut q = EventQueue::new(2).unwrap();
    let a = q.admit(1).unwrap();
    let b = q.admit(1).unwrap();
    assert_eq!((a.seq, b.seq), (0, 1));
    assert_eq!(q.admit(1), Err(AdmitError::LimitExhausted { limit: 2 }));
    // Dispatching everything must not resurrect the sequence space.
    q.dispatch().unwrap();
    q.dispatch().unwrap();
    assert_eq!(q.admit(5), Err(AdmitError::LimitExhausted { limit: 2 }));
}

#[test]
fn invalid_limit_is_rejected_at_construction() {
    let err = EventQueue::new(-7).unwrap_err();
    assert_eq!(err, QueueError::InvalidLimit { limit: -7 });
}

#[test]
fn replay_of_recorded_script_is_deterministic() {
    let script = vec![
        Action::Admit(4), // seq 0
        Action::Admit(1), // seq 1
        Action::Admit(4), // seq 2
        Action::Dispatch, // -> (1, 1), now = 1
        Action::Dispatch, // -> (4, 0), now = 4
        Action::Dispatch, // -> (4, 2), now = 4
        Action::Admit(6), // seq 3; tick >= now, so admitted
        Action::Dispatch, // -> (6, 3), now = 6
    ];
    let first = attos_simulator::run(&script, 65_536).unwrap();
    // Same script, fresh queue: identical receipt (determinism).
    let second = attos_simulator::run(&script, 65_536).unwrap();
    assert_eq!(first, second);
    assert_eq!(
        first,
        Replay {
            trace: vec![
                Some(ev(1, 1)),
                Some(ev(4, 0)),
                Some(ev(4, 2)),
                Some(ev(6, 3)),
            ],
            now: 6,
        }
    );
    assert!(attos_simulator::verify_replay(&script, &first, 65_536).is_ok());
}

#[test]
fn replay_mismatch_reports_both_receipts() {
    let script = vec![Action::Admit(1), Action::Dispatch];
    let actual = attos_simulator::run(&script, 65_536).unwrap();
    // A receipt recorded from a different run: trace and clock both differ.
    let wrong = Replay {
        trace: vec![Some(ev(2, 0))],
        now: 2,
    };
    let err = attos_simulator::verify_replay(&script, &wrong, 65_536).unwrap_err();
    let VerifyError::Mismatch(m) = err else {
        panic!("expected a mismatch, got {err:?}");
    };
    assert_eq!(m.expected, wrong);
    assert_eq!(m.actual, actual);

    // A script that trips an admit error fails verification too.
    let bad = vec![Action::Admit(3), Action::Dispatch, Action::Admit(0)];
    let err = attos_simulator::verify_replay(&bad, &wrong, 65_536).unwrap_err();
    assert!(matches!(err, VerifyError::Run(RunError::Admit(_))));
}

#[test]
fn large_admission_limit_stays_ordered() {
    // Sequence space large enough for many events; ordering must still be
    // (tick, seq) even when admissions arrive in worst-case reverse order.
    let mut q = EventQueue::new(1_000).unwrap();
    for tick in (0..200u64).rev() {
        q.admit(tick).unwrap();
    }
    let mut prev_tick = 0;
    let mut count = 0;
    while let Some(e) = q.dispatch() {
        assert!(e.tick >= prev_tick, "dispatch order regressed");
        prev_tick = e.tick;
        count += 1;
    }
    assert_eq!(count, 200);
    assert_eq!(q.now(), 199);
}