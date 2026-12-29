//! Integration: simulator dispatch traces against the spec's
//! event-order contract (atto-os-spec, `event_order`).
//!
//! The simulator's `EventQueue` admits by `(tick, seq)` and rejects past
//! ticks and exhausted sequence space. Its dispatch trace must be
//! canonical, and its admission-ordered trace must validate under the
//! spec's `EventOrderPolicy`.

use attos_simulator::{Action, AdmitError, EventQueue, RunError};
use attos_spec::event_order::{validate, Event as SpecEvent, EventOrderPolicy};

fn to_spec(events: &[attos_simulator::Event]) -> Vec<SpecEvent> {
    events
        .iter()
        .map(|e| SpecEvent { tick: e.tick, seq: e.seq })
        .collect()
}

#[test]
fn dispatch_trace_is_canonical_and_admissions_validate() {
    // Dispatch order is (tick, seq): a later tick can carry a smaller
    // admission sequence, so a dispatch trace is not sequence-increasing
    // and is not the input shape spec::validate expects. What must hold:
    // the trace is already canonical, and the admission-ordered trace
    // (sequence order) validates under the spec.
    let replay = attos_simulator::run(
        &[
            Action::Admit(9),
            Action::Admit(4),
            Action::Admit(4),
            Action::Dispatch,
            Action::Dispatch,
            Action::Dispatch,
            Action::Dispatch,
        ],
        4,
    )
    .unwrap();
    let dispatched: Vec<attos_simulator::Event> = replay.trace.into_iter().flatten().collect();
    assert_eq!(
        dispatched.iter().map(|e| (e.tick, e.seq)).collect::<Vec<_>>(),
        vec![(4, 1), (4, 2), (9, 0)]
    );
    assert_eq!(
        attos_spec::event_order::canonical(&to_spec(&dispatched)),
        to_spec(&dispatched)
    );

    // Admission order (seq 0, 1, 2) with non-decreasing ticks validates.
    let mut queue = EventQueue::new(4).unwrap();
    let admitted: Vec<attos_simulator::Event> = vec![
        queue.admit(4).unwrap(),
        queue.admit(4).unwrap(),
        queue.admit(9).unwrap(),
    ];
    assert!(validate(&to_spec(&admitted), EventOrderPolicy { seq_space: 16 }).is_ok());
}

#[test]
fn past_tick_rejection_matches_spec_past_event() {
    let mut queue = EventQueue::new(4).unwrap();
    queue.admit(10).unwrap();
    queue.dispatch().unwrap();
    assert_eq!(
        queue.admit(9),
        Err(AdmitError::PastTick { tick: 9, now: 10 })
    );
    // The spec rejects the same trace as a past event.
    let policy = EventOrderPolicy { seq_space: 16 };
    assert!(validate(
        &[SpecEvent { tick: 10, seq: 0 }, SpecEvent { tick: 9, seq: 1 }],
        policy
    )
    .is_err());
}

#[test]
fn sequence_exhaustion_rejects_not_wraps() {
    let mut queue = EventQueue::new(2).unwrap();
    queue.admit(0).unwrap();
    queue.admit(0).unwrap();
    assert_eq!(
        queue.admit(0),
        Err(AdmitError::LimitExhausted { limit: 2 })
    );
    assert_eq!(queue.admitted(), 2);
    // run() propagates the same failure.
    assert!(matches!(
        attos_simulator::run(&[Action::Admit(0), Action::Admit(0), Action::Admit(0)], 2),
        Err(RunError::Admit(AdmitError::LimitExhausted { limit: 2 }))
    ));
}
