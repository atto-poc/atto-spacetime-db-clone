# Finite WAL protocol model

Run `node formal/wal-model.mjs`. This independent explicit-state model enumerates the reachable graph to a fixed point (not merely a depth cutoff). Bounds: two accounts with two units total, two request IDs, two amounts, two directions, single in-flight operation. Crash outcomes distinguish unsynced frames lost/survived, synced frames, uncertain storage errors, recovery, and acknowledgement loss. The abstract model assumes previously synced frames survive, and complete surviving frames are validated and synced before recovery exposure. Partial failure abstracts a tail requiring explicit repair. It does not model bytes, OS locks, fsync correctness, allocation failure, or concurrency before mailbox serialization.

Invariants: durable prefix publication, conservation, replay-valid unique IDs, acknowledgement retention, recovered idle visibility. Five defective transitions must produce counterexamples. This is a proof over the stated finite abstraction, not a proof of the Rust implementation or actual disk durability. No guest compilation is implied.

Executed at authoring using the same model function in V8: 150 reachable states, 637 transitions, 5/5 defective variants rejected. Counterexample paths are emitted by the gate.

## Relational finite model

Run `node formal/relational-model.mjs`. Two tables, IDs 1/2, keys a/b, two possible parent IDs, batches of one or two operations. Compare the indexed model with an independent row-scan oracle at every edge of the reachable state graph, including unchanged state on rejection. Finite result: 63 states, 51156 edges, 5516 commits and 45640 rejections. Four mutants detected. Revision counters, real Rust memory, concurrency, storage, resource bounds beyond this abstraction and guest execution are not modeled. This is a model of the proposed relational contract, not proof of PR #2's implementation.
