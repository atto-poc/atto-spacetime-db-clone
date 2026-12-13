use atto_spacetime_db_clone::{durable::*, *};
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "atto-wal-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn path(&self) -> PathBuf { self.0.join("db.wal") }
}
impl Drop for Temp {
    fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); }
}
fn t(id: u64, amount: u64) -> Transfer {
    Transfer { id, source: 0, destination: 1, amount }
}

#[test]
fn restart_preserves_commit_retry_cursor_and_rejection() {
    let tmp = Temp::new();
    let path = tmp.path();
    let mut db = DurableDatabase::create(&path).unwrap();
    let first = db.reduce(t(1, 35)).unwrap();
    let before = fs::metadata(&path).unwrap().len();
    assert!(matches!(db.reduce(t(2, 100)), Err(WalError::Domain(Error::InsufficientFunds))));
    assert!(matches!(db.reduce(t(1, 35)), Ok(Outcome::Duplicate(_))));
    assert_eq!(fs::metadata(&path).unwrap().len(), before);
    assert!(DurableDatabase::create(&path).is_err());
    drop(db);
    let mut db = DurableDatabase::open(&path, TailPolicy::Reject).unwrap();
    let c = match first { Outcome::Committed(c) => c, _ => panic!("commit") };
    assert_eq!(db.reduce(t(1, 35)).unwrap(), Outcome::Duplicate(c));
    assert!(matches!(db.reduce(t(1, 34)), Err(WalError::Domain(Error::Conflict))));
    db.reduce(t(2, 5)).unwrap();
    assert_eq!(db.snapshot().unwrap(), Snapshot { revision: 2, rows: [60, 60, 0] });
    assert_eq!(db.changes_after(1).unwrap().len(), 1);
    drop(db);
    let db = DurableDatabase::open(&path, TailPolicy::Reject).unwrap();
    assert_eq!(db.snapshot().unwrap().revision, 2);
}

#[test]
fn every_partial_tail_is_rejected_or_explicitly_repaired() {
    let tmp = Temp::new();
    let path = tmp.path();
    let mut db = DurableDatabase::create(&path).unwrap();
    db.reduce(t(1, 1)).unwrap();
    db.reduce(t(2, 1)).unwrap();
    drop(db);
    let complete = fs::read(&path).unwrap();
    let prefix = complete.len() - FRAME_SIZE;
    for n in 1..FRAME_SIZE {
        fs::write(&path, &complete[..prefix + n]).unwrap();
        assert!(matches!(DurableDatabase::open(&path, TailPolicy::Reject), Err(WalError::IncompleteTail)));
        assert_eq!(fs::metadata(&path).unwrap().len(), (prefix + n) as u64);
        let mut recovered = DurableDatabase::open(&path, TailPolicy::TruncateIncomplete).unwrap();
        assert_eq!(recovered.snapshot().unwrap().revision, 1);
        assert_eq!(fs::metadata(&path).unwrap().len(), prefix as u64);
        recovered.reduce(t(2, 1)).unwrap();
        drop(recovered);
        assert_eq!(fs::read(&path).unwrap(), complete);
    }
}

#[test]
fn corrupt_complete_frames_never_repaired() {
    let tmp = Temp::new();
    let path = tmp.path();
    let mut db = DurableDatabase::create(&path).unwrap();
    db.reduce(t(1, 1)).unwrap();
    drop(db);
    let mut bytes = fs::read(&path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert!(matches!(DurableDatabase::open(&path, TailPolicy::TruncateIncomplete), Err(WalError::CorruptFrame)));
    assert_eq!(fs::read(&path).unwrap(), bytes);
    fs::write(&path, b"invalid").unwrap();
    assert!(matches!(DurableDatabase::open(&path, TailPolicy::Reject), Err(WalError::InvalidHeader)));
}

#[test]
fn oversized_file_is_rejected_without_unbounded_allocation() {
    let tmp = Temp::new();
    let path = tmp.path();
    drop(DurableDatabase::create(&path).unwrap());
    let mut file = OpenOptions::new().write(true).open(&path).unwrap();
    file.seek(SeekFrom::Start((MAX_COMMITS * FRAME_SIZE + 9) as u64)).unwrap();
    file.write_all(&[1]).unwrap();
    drop(file);
    assert!(matches!(DurableDatabase::open(&path, TailPolicy::Reject), Err(WalError::TooLarge)));
}

#[test]
fn durable_actor_restarts_with_deduplication() {
    let tmp = Temp::new();
    let path = tmp.path();
    let actor = DatabaseActor::spawn_durable(DurableDatabase::create(&path).unwrap(), 2).unwrap();
    std::thread::scope(|s| {
        let handles: Vec<_> = (0..8).map(|_| {
            let a = &actor;
            s.spawn(move || a.reduce_blocking(t(1, 35)).unwrap())
        }).collect();
        let count = handles.into_iter().map(|h| h.join().unwrap())
            .filter(|o| matches!(o, Outcome::Committed(_))).count();
        assert_eq!(count, 1);
    });
    drop(actor);
    let actor = DatabaseActor::spawn_durable(DurableDatabase::open(&path, TailPolicy::Reject).unwrap(), 0).unwrap();
    assert!(matches!(actor.reduce_blocking(t(1, 35)), Ok(Outcome::Duplicate(_))));
    assert_eq!(actor.snapshot_blocking().unwrap(), Snapshot { revision: 1, rows: [65, 55, 0] });
    assert_eq!(actor.changes_after_blocking(0).unwrap().len(), 1);
}
