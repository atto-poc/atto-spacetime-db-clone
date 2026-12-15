# Atto Spacetime DB clone

Independent, educational SpacetimeDB-inspired proof of concept: one database
actor owns a typed relational-style account table and serializes reducer calls.
No upstream code is copied. This is not a compatible database server.

## Implemented in the reference
- Typed transfer reducer with atomic debit/credit and checked arithmetic.
- One single-owner Rust worker per database, bounded synchronous mailbox.
- Committed monotonic revisions, retry deduplication, conflicting-ID rejection.
- Snapshot plus exclusive revision cursor (pull-based change feed).
- In-memory replay validates full before/after images and revision order.
- Bounded history: stop accepting new commits at 1024, preserve exact retries.

## Run
```sh
cargo test --locked --offline
cargo test --locked --offline --release
atto-java --check
atto-java
```

The Atto fixture in src/main.atto models serial reducer transitions with the
same synthetic account balances and retry scenario as the Rust contract tests.
Expected Atto output: PASS spacetime-db. The syntax follows an existing Atto
ledger example; this repository's guest execution is NOT_EXECUTED until a
compiler run is recorded. The proposed actor surface in design/database_actor.atto
is commented design material, not executable. Rust tests are host-only evidence.

## Semantics and limits
The database starts with balances [100, 20, 0]. A successful transfer increments
the revision once; rejection or exact retry changes neither rows nor journal.
IDs are scoped to a database and only committed IDs are reserved. The current
actor offers blocking host calls, not Atto-native suspension or network RPC.
The feed is a cursor-based pull API, not reactive SQL or push subscriptions.
The journal is memory-only: no filesystem durability, crash recovery,
cross-database messaging, authentication, deployment or SQL engine yet.
Atomicity covers returned domain errors, not process crashes or allocator failure.
The single worker establishes a total processing order, not an arrival-order
guarantee across different producer threads.

## Next milestones
1. Compile and run the Atto fixture; replace the serial class with a real
   sealed-state actor and typed messages on supported compiler backends.
2. Generalize typed tables, primary keys, secondary indexes and multi-table
   transactions; add a transactional query/subscription model.
3. Add durable framed WAL, fsync policy, recovery, snapshots and fault injection.
4. Add bounded subscriber queues, transactional outbox, receiver deduplication,
   authenticated identities and explicit suspension boundaries.
5. Model-check commit/retry/cursor/recovery invariants and qualify AOT backends.
6. Benchmark latency, throughput, memory and recovery against pinned workloads.

See docs/invariants.md for the initial verification contract.

## Local WAL prototype (milestone 2)

Rust now includes an opt-in single-owner file WAL with sync-before-publication,
strict restart validation and explicit incomplete-tail repair. The original
in-memory API remains unchanged. Use `durable::DurableDatabase::create` or
`open`, then `DatabaseActor::spawn_durable` to run it through the mailbox.
See [WAL v1](docs/wal-v1.md) for the failure model, limitations and test plan.
The Atto replay fixture in `design/replay_contract.atto` is NOT_EXECUTED and
outside package source roots; it does not implement storage. Earlier in-memory
limits above still apply to the original API.

## Typed relational prototype

The independent in-memory `relational::Catalog` supports indexed typed product and order tables, bounded batches, atomic publication and deferred foreign keys. It is not yet wired to the actor/WAL. See [semantics and limits](docs/relational.md).
