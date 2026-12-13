use atto_spacetime_db_clone::*;

fn transfer(id: u64, source: usize, destination: usize, amount: u64) -> Transfer {
    Transfer { id, source, destination, amount }
}

#[test]
fn shared_atto_scenario() {
    let mut db = Database::default();
    let t = transfer(1, 0, 1, 35);
    let first = match db.reduce(t).unwrap() {
        Outcome::Committed(c) => c,
        _ => panic!("first commit expected"),
    };
    assert_eq!(db.reduce(t), Ok(Outcome::Duplicate(first)));
    assert_eq!(db.reduce(transfer(1, 0, 1, 34)), Err(Error::Conflict));
    assert_eq!(db.reduce(transfer(2, 1, 2, 56)), Err(Error::InsufficientFunds));
    assert_eq!(db.snapshot().revision, 1);
    assert!(matches!(db.reduce(transfer(2, 1, 2, 40)), Ok(Outcome::Committed(_))));
    assert_eq!(db.reduce(transfer(3, 2, 2, 1)), Err(Error::Invalid));
    assert_eq!(db.reduce(transfer(3, 3, 2, 1)), Err(Error::Invalid));
    assert_eq!(db.snapshot(), Snapshot { revision: 2, rows: [65, 15, 40] });
    assert_eq!(db.changes_after(0).unwrap().len(), 2);
}

#[test]
fn exhaustive_two_request_histories() {
    let candidates: Vec<_> = (0..4).flat_map(|s| (0..4).flat_map(move |d|
        [0, 1, 20, 120, 121].into_iter().map(move |a| (s, d, a)))).collect();
    for &(s1, d1, a1) in &candidates {
        for &(s2, d2, a2) in &candidates {
            let mut db = Database::default();
            let mut expected = INITIAL;
            let mut rev = 0;
            for (id, (s, d, a)) in [(1, (s1, d1, a1)), (2, (s2, d2, a2))] {
                let before = db.snapshot();
                let t = transfer(id, s, d, a);
                let got = db.reduce(t);
                if s >= 3 || d >= 3 || s == d || a == 0 {
                    assert_eq!(got, Err(Error::Invalid));
                    assert_eq!(db.snapshot(), before);
                } else if expected[s] < a {
                    assert_eq!(got, Err(Error::InsufficientFunds));
                    assert_eq!(db.snapshot(), before);
                } else {
                    expected[s] -= a;
                    expected[d] += a;
                    rev += 1;
                    let c = match got.unwrap() {
                        Outcome::Committed(c) => c,
                        _ => panic!("expected new commit"),
                    };
                    assert_eq!(c.revision, rev);
                    assert_eq!(db.reduce(t), Ok(Outcome::Duplicate(c)));
                }
                assert_eq!(db.snapshot(), Snapshot { revision: rev, rows: expected });
                assert_eq!(expected.iter().sum::<u64>(), 120);
            }
            let history = db.changes_after(0).unwrap();
            assert_eq!(Database::replay(&history).unwrap().snapshot(), db.snapshot());
        }
    }
}

#[test]
fn cursor_and_replay_reject_invalid_history() {
    let mut db = Database::default();
    db.reduce(transfer(1, 0, 1, 1)).unwrap();
    let snapshot = db.snapshot();
    db.reduce(transfer(2, 0, 1, 1)).unwrap();
    let history = db.changes_after(0).unwrap();
    assert_eq!(db.changes_after(snapshot.revision).unwrap(), history[1..]);
    assert!(db.changes_after(2).unwrap().is_empty());
    assert_eq!(db.changes_after(3), Err(Error::FutureRevision));
    let mut tampered = history.clone();
    tampered[1].after[0] += 1;
    assert!(matches!(Database::replay(&tampered), Err(Error::InvalidHistory)));
    assert!(matches!(Database::replay(&[history[1], history[0]]), Err(Error::InvalidHistory)));
    assert!(matches!(Database::replay(&[history[0], history[0]]), Err(Error::InvalidHistory)));
}

#[test]
fn bounded_history_preserves_duplicate_replies() {
    let mut db = Database::default();
    let first = transfer(1, 0, 1, 1);
    let c = match db.reduce(first).unwrap() {
        Outcome::Committed(c) => c,
        _ => panic!("expected commit"),
    };
    for id in 2..=MAX_COMMITS as u64 {
        let (s, d) = if id % 2 == 0 { (1, 0) } else { (0, 1) };
        db.reduce(transfer(id, s, d, 1)).unwrap();
    }
    let before = db.snapshot();
    assert_eq!(db.reduce(first), Ok(Outcome::Duplicate(c)));
    assert_eq!(db.reduce(transfer(MAX_COMMITS as u64 + 1, 0, 1, 1)), Err(Error::HistoryFull));
    assert_eq!(db.snapshot(), before);
}

#[test]
fn concurrent_mailbox_retries_commit_once() {
    let actor = DatabaseActor::spawn(2).unwrap();
    let outcomes = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..16).map(|_| {
            let a = &actor;
            scope.spawn(move || a.reduce_blocking(transfer(1, 0, 1, 35)).unwrap())
        }).collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect::<Vec<_>>()
    });
    assert_eq!(outcomes.iter().filter(|o| matches!(o, Outcome::Committed(_))).count(), 1);
    assert_eq!(actor.snapshot_blocking().unwrap(), Snapshot { revision: 1, rows: [65, 55, 0] });
    assert_eq!(actor.changes_after_blocking(0).unwrap().len(), 1);
}

#[test]
fn independent_database_actors_and_cursor() {
    let a = DatabaseActor::spawn(0).unwrap();
    let b = DatabaseActor::spawn(1).unwrap();
    let snap = a.snapshot_blocking().unwrap();
    a.reduce_blocking(transfer(1, 0, 2, 10)).unwrap();
    let changes = a.changes_after_blocking(snap.revision).unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].before, snap.rows);
    assert_eq!(changes[0].after, a.snapshot_blocking().unwrap().rows);
    assert_eq!(b.snapshot_blocking().unwrap().rows, INITIAL);
    assert_eq!(b.snapshot_blocking().unwrap().revision, 0);
}
