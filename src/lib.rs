#![forbid(unsafe_code)]
//! A small database actor with optional local WAL persistence.
pub mod durable;
pub mod relational;
use std::collections::BTreeMap;
use std::sync::mpsc::{self, SyncSender};
use std::thread::{self, JoinHandle};

pub const INITIAL: [u64; 3] = [100, 20, 0];
pub const MAX_COMMITS: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Transfer {
    pub id: u64,
    pub source: usize,
    pub destination: usize,
    pub amount: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Commit {
    pub revision: u64,
    pub request: Transfer,
    pub before: [u64; 3],
    pub after: [u64; 3],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Committed(Commit),
    Duplicate(Commit),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Invalid,
    Conflict,
    InsufficientFunds,
    Overflow,
    HistoryFull,
    FutureRevision,
    InvalidHistory,
    Closed,
    Storage,
    Poisoned,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub revision: u64,
    pub rows: [u64; 3],
}

#[derive(Clone)]
pub struct Database {
    rows: [u64; 3],
    ids: BTreeMap<u64, Commit>,
    journal: Vec<Commit>,
}

impl Default for Database {
    fn default() -> Self {
        Self { rows: INITIAL, ids: BTreeMap::new(), journal: Vec::new() }
    }
}

impl Database {
    pub fn snapshot(&self) -> Snapshot {
        Snapshot { revision: self.journal.len() as u64, rows: self.rows }
    }

    // All fallible domain checks occur before publication.
    pub fn reduce(&mut self, t: Transfer) -> Result<Outcome, Error> {
        if t.id == 0 || t.amount == 0 || t.source >= 3 || t.destination >= 3
            || t.source == t.destination
        {
            return Err(Error::Invalid);
        }
        if let Some(c) = self.ids.get(&t.id) {
            return if c.request == t { Ok(Outcome::Duplicate(*c)) }
                else { Err(Error::Conflict) };
        }
        if self.journal.len() >= MAX_COMMITS {
            return Err(Error::HistoryFull);
        }
        let before = self.rows;
        let mut after = before;
        after[t.source] = before[t.source].checked_sub(t.amount)
            .ok_or(Error::InsufficientFunds)?;
        after[t.destination] = before[t.destination].checked_add(t.amount)
            .ok_or(Error::Overflow)?;
        let c = Commit {
            revision: self.journal.len() as u64 + 1,
            request: t,
            before,
            after,
        };
        self.ids.insert(t.id, c);
        self.journal.push(c);
        self.rows = after;
        Ok(Outcome::Committed(c))
    }

    /// Exclusive cursor: returns only committed changes after the given revision.
    /// Read snapshot first, then resume from its revision without losing commits.
    pub fn changes_after(&self, revision: u64) -> Result<Vec<Commit>, Error> {
        if revision > self.journal.len() as u64 {
            return Err(Error::FutureRevision);
        }
        Ok(self.journal[revision as usize..].to_vec())
    }

    /// Validate each recorded transition, including sequence and before/after images.
    /// This is in-memory replay, NOT a crash-safe persistent journal.
    pub fn replay(history: &[Commit]) -> Result<Self, Error> {
        let mut db = Self::default();
        for expected in history {
            match db.reduce(expected.request) {
                Ok(Outcome::Committed(actual)) if actual == *expected => {},
                _ => return Err(Error::InvalidHistory),
            }
        }
        Ok(db)
    }
}

enum Message {
    Reduce(Transfer, mpsc::Sender<Result<Outcome, Error>>),
    Snapshot(mpsc::Sender<Result<Snapshot, Error>>),
    Changes(u64, mpsc::Sender<Result<Vec<Commit>, Error>>),
    Stop,
}

/// One worker owns all mutable state; clients communicate through a bounded mailbox.
/// Blocking host calls are explicit; this does not claim Atto suspension semantics.
pub struct DatabaseActor {
    tx: SyncSender<Message>,
    worker: Option<JoinHandle<()>>,
}

impl DatabaseActor {
    pub fn spawn(mailbox_capacity: usize) -> std::io::Result<Self> {
        Self::spawn_with(Storage::Memory(Database::default()), mailbox_capacity)
    }

    /// Move an exclusively owned durable database into a single-owner worker.
    pub fn spawn_durable(db: durable::DurableDatabase, mailbox_capacity: usize) -> std::io::Result<Self> {
        Self::spawn_with(Storage::Durable(db), mailbox_capacity)
    }

    fn spawn_with(mut db: Storage, mailbox_capacity: usize) -> std::io::Result<Self> {
        let (tx, rx) = mpsc::sync_channel(mailbox_capacity);
        let worker = thread::Builder::new().name("database-actor".into()).spawn(move || {
            while let Ok(msg) = rx.recv() {
                match msg {
                    Message::Reduce(t, reply) => { let _ = reply.send(db.reduce(t)); }
                    Message::Snapshot(reply) => { let _ = reply.send(db.snapshot()); }
                    Message::Changes(r, reply) => { let _ = reply.send(db.changes_after(r)); }
                    Message::Stop => break,
                }
            }
        })?;
        Ok(Self { tx, worker: Some(worker) })
    }

    pub fn reduce_blocking(&self, t: Transfer) -> Result<Outcome, Error> {
        let (tx, rx) = mpsc::channel();
        self.tx.send(Message::Reduce(t, tx)).map_err(|_| Error::Closed)?;
        rx.recv().map_err(|_| Error::Closed)?
    }

    pub fn snapshot_blocking(&self) -> Result<Snapshot, Error> {
        let (tx, rx) = mpsc::channel();
        self.tx.send(Message::Snapshot(tx)).map_err(|_| Error::Closed)?;
        rx.recv().map_err(|_| Error::Closed)?
    }

    pub fn changes_after_blocking(&self, revision: u64) -> Result<Vec<Commit>, Error> {
        let (tx, rx) = mpsc::channel();
        self.tx.send(Message::Changes(revision, tx)).map_err(|_| Error::Closed)?;
        rx.recv().map_err(|_| Error::Closed)?
    }
}

impl Drop for DatabaseActor {
    fn drop(&mut self) {
        // No public sender clones: all borrowed calls have ended before Drop.
        let _ = self.tx.send(Message::Stop);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

enum Storage {
    Memory(Database),
    Durable(durable::DurableDatabase),
}

fn storage_error(error: durable::WalError) -> Error {
    match error {
        durable::WalError::Domain(e) => e,
        durable::WalError::Poisoned => Error::Poisoned,
        _ => Error::Storage,
    }
}

impl Storage {
    fn reduce(&mut self, t: Transfer) -> Result<Outcome, Error> {
        match self {
            Self::Memory(db) => db.reduce(t),
            Self::Durable(db) => db.reduce(t).map_err(storage_error),
        }
    }
    fn snapshot(&self) -> Result<Snapshot, Error> {
        match self {
            Self::Memory(db) => Ok(db.snapshot()),
            Self::Durable(db) => db.snapshot().map_err(storage_error),
        }
    }
    fn changes_after(&self, r: u64) -> Result<Vec<Commit>, Error> {
        match self {
            Self::Memory(db) => db.changes_after(r),
            Self::Durable(db) => db.changes_after(r).map_err(storage_error),
        }
    }
}
