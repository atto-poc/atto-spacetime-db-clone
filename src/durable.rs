//! Versioned fixed-size write-ahead log for a single exclusive owner.
//! A successful commit is synced before publication. Any append/sync error
//! poisons the handle; its outcome is uncertain until recovery and retry.
use crate::{Commit, Database, Error, Outcome, Snapshot, Transfer, MAX_COMMITS};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

const HEADER: &[u8; 9] = b"ATTO-WAL\x01";
const PAYLOAD: usize = 88;
pub const FRAME_SIZE: usize = PAYLOAD + 8;
const MAX_BYTES: usize = HEADER.len() + MAX_COMMITS * FRAME_SIZE;

#[derive(Debug)]
pub enum WalError {
    Io(io::Error),
    Domain(Error),
    InvalidHeader,
    CorruptFrame,
    IncompleteTail,
    TooLarge,
    Poisoned,
}

impl From<io::Error> for WalError {
    fn from(e: io::Error) -> Self { Self::Io(e) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TailPolicy {
    Reject,
    /// Operator explicitly accepts losing a partial final unacknowledged frame.
    TruncateIncomplete,
}

// FNV-1a detects accidental corruption; this is not authentication.
fn checksum(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
    })
}

fn encode(c: Commit) -> [u8; FRAME_SIZE] {
    let mut frame = [0u8; FRAME_SIZE];
    let values = [
        c.revision, c.request.id, c.request.source as u64,
        c.request.destination as u64, c.request.amount,
        c.before[0], c.before[1], c.before[2],
        c.after[0], c.after[1], c.after[2],
    ];
    for (i, value) in values.iter().enumerate() {
        frame[i * 8..i * 8 + 8].copy_from_slice(&value.to_le_bytes());
    }
    let hash = checksum(&frame[..PAYLOAD]);
    frame[PAYLOAD..].copy_from_slice(&hash.to_le_bytes());
    frame
}

fn decode(frame: &[u8]) -> Result<Commit, WalError> {
    if frame.len() != FRAME_SIZE { return Err(WalError::CorruptFrame); }
    let word = |i: usize| {
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&frame[i * 8..i * 8 + 8]);
        u64::from_le_bytes(bytes)
    };
    if checksum(&frame[..PAYLOAD]) != word(11) {
        return Err(WalError::CorruptFrame);
    }
    Ok(Commit {
        revision: word(0),
        request: Transfer {
            id: word(1),
            source: usize::try_from(word(2)).map_err(|_| WalError::CorruptFrame)?,
            destination: usize::try_from(word(3)).map_err(|_| WalError::CorruptFrame)?,
            amount: word(4),
        },
        before: [word(5), word(6), word(7)],
        after: [word(8), word(9), word(10)],
    })
}

pub struct DurableDatabase {
    file: File,
    db: Database,
    poisoned: bool,
}

impl DurableDatabase {
    /// Caller must ensure exclusive ownership of this path, including other
    /// processes and aliases. No OS lock or directory fsync is implemented.
    pub fn create(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let mut file = OpenOptions::new().read(true).write(true).create_new(true).open(path)?;
        file.write_all(HEADER)?;
        file.sync_all()?;
        Ok(Self { file, db: Database::default(), poisoned: false })
    }

    /// Strict recovery by default; never silently discard a complete frame.
    /// The same exclusive-path ownership requirement applies as for create.
    pub fn open(path: impl AsRef<Path>, policy: TailPolicy) -> Result<Self, WalError> {
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        let mut bytes = Vec::new();
        (&mut file).take((MAX_BYTES + 1) as u64).read_to_end(&mut bytes)?;
        if bytes.len() > MAX_BYTES { return Err(WalError::TooLarge); }
        if !bytes.starts_with(HEADER) { return Err(WalError::InvalidHeader); }
        let payload = &bytes[HEADER.len()..];
        let frames = payload.chunks_exact(FRAME_SIZE);
        let tail = frames.remainder().len();
        let history = frames.map(decode).collect::<Result<Vec<_>, _>>()?;
        let db = Database::replay(&history).map_err(|_| WalError::CorruptFrame)?;
        if tail != 0 {
            match policy {
                TailPolicy::Reject => return Err(WalError::IncompleteTail),
                TailPolicy::TruncateIncomplete => {
                    file.set_len((bytes.len() - tail) as u64)?;
                    file.sync_all()?;
                }
            }
        }
        file.seek(SeekFrom::End(0))?;
        // A complete frame from a previously uncertain append may have survived
        // only in cache. Sync before exposing it as a recovered commit.
        file.sync_all()?;
        Ok(Self { file, db, poisoned: false })
    }

    fn healthy(&self) -> Result<(), WalError> {
        if self.poisoned { Err(WalError::Poisoned) } else { Ok(()) }
    }

    pub fn snapshot(&self) -> Result<Snapshot, WalError> {
        self.healthy()?;
        Ok(self.db.snapshot())
    }

    pub fn changes_after(&self, revision: u64) -> Result<Vec<Commit>, WalError> {
        self.healthy()?;
        self.db.changes_after(revision).map_err(WalError::Domain)
    }

    pub fn reduce(&mut self, request: Transfer) -> Result<Outcome, WalError> {
        self.reduce_with(request, |file, frame| {
            file.write_all(frame)?;
            file.sync_all()
        })
    }

    fn reduce_with(
        &mut self, request: Transfer,
        persist: impl FnOnce(&mut File, &[u8]) -> io::Result<()>,
    ) -> Result<Outcome, WalError> {
        self.healthy()?;
        // Bounded copy-on-write staging: optimize only after measuring.
        let mut staged = self.db.clone();
        let outcome = staged.reduce(request).map_err(WalError::Domain)?;
        if let Outcome::Committed(commit) = outcome {
            if let Err(e) = persist(&mut self.file, &encode(commit)) {
                self.poisoned = true;
                return Err(WalError::Io(e));
            }
            self.db = staged;
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn uncertain_sync_poison_and_retry() {
        let dir = std::env::temp_dir().join(format!("atto-wal-unit-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("db");
        let mut db = DurableDatabase::create(&path).unwrap();
        let t = Transfer { id: 1, source: 0, destination: 1, amount: 5 };
        let result = db.reduce_with(t, |file, frame| {
            file.write_all(frame)?;
            Err(io::Error::other("injected sync failure"))
        });
        assert!(matches!(result, Err(WalError::Io(_))));
        assert_eq!(db.db.snapshot().revision, 0);
        assert!(matches!(db.snapshot(), Err(WalError::Poisoned)));
        assert!(matches!(db.reduce(t), Err(WalError::Poisoned)));
        drop(db);
        let mut recovered = DurableDatabase::open(&path, TailPolicy::Reject).unwrap();
        assert!(matches!(recovered.reduce(t), Ok(Outcome::Duplicate(_))));
        assert_eq!(recovered.snapshot().unwrap().revision, 1);
        drop(recovered);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
