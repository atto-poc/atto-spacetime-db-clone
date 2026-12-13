# Typed relations prototype

A private generic Relation<R> maintains a primary BTreeMap and unique
secondary index. Catalog exposes two typed tables, Product and Order.
A transaction stages a bounded clone, performs up to 32 operations, checks
all order-to-product foreign keys, then publishes the new state and revision.
Per-table rows are bounded at 256 and key strings at 64 UTF-8 bytes.
Uniqueness is checked per operation (key swaps require an explicit temporary
key); referential integrity is checked at commit (parent/child may be inserted
or removed in either order). Failure does not publish the staged state.

This is an in-memory static schema, independent of the transfer actor and
WAL. Inventory quantity is a field only; no business rule automatically
decrements stock when orders are inserted. There is no SQL, durability,
authorization, subscriptions, request deduplication, concurrent transactions,
or dynamic schema yet. Do not use for production data.

Tests check primary/secondary index maintenance, multi-table rollback,
deferred foreign keys, invalid rows, revision and resource bounds. Rust
execution is NOT_EXECUTED until an actual passing compiler run is recorded.
