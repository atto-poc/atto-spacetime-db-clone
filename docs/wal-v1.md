# WAL v1: recovery and failure model

The local Rust reference stores a 9-byte magic/version header followed by
fixed-size 96-byte frames. Each frame contains eleven little-endian u64
words (revision, ID, source, destination, amount, three before balances,
three after balances) and a final FNV-1a checksum. The checksum detects
accidental corruption; it does not authenticate data.

One exclusive owner per file is a caller obligation. The actor moves the
file handle into its worker. No OS locking, replication, directory sync,
checkpointing, compaction, adversarial integrity or cross-process writer
coordination is implemented. In particular the pathname of a newly created
file is not claimed crash-durable. Existing-file guarantees assume the file
system and device honor sync_all and do not corrupt previously synced data.

For a new commit: stage a bounded copy of state, validate, append a complete
frame, sync_all, publish state, reply. Exact retry and domain rejection do
not append. Append/sync failure poisons the handle: all reads and writes
fail until it is closed and recovered. Failure is an uncertain outcome,
not a promise that a transaction aborted. Retry with the same request ID
and payload after recovery.

Recovery checks header, finite size, checksum, ordered revisions, replayed
before/after images and duplicate IDs before returning state. A complete
invalid frame is fatal. Strict mode rejects incomplete tails unchanged;
explicit repair mode truncates only the incomplete final frame after
validating the complete prefix, then syncs. A complete valid but previously
unacknowledged frame is replayed; recovery syncs before exposing it.
Repair assumes incomplete bytes are an unacknowledged torn append, not
corruption of a previously acknowledged frame. Never use repair if that
assumption is uncertain.

Tests enumerate all 95 partial-frame boundaries, reject complete-frame
corruption and oversized input, check reopen/retry, actor restart, and
inject an uncertain sync error. These are executable fault models, not
power-cut or filesystem qualification tests. The in-memory implementation
remains the independent transition oracle. Guest Atto persistence is not
implemented or verified.
