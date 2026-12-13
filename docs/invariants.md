# Initial verification contract

The state is (rows, committed history, committed request index).
A reducer is a deterministic transition over this state.

For every successful new transfer:
- All balances are nonnegative and sum to 120.
- Exactly one journal entry is appended; its revision equals the new length.
- Its before image matches the preceding state and its after image the new state.
- A committed ID maps to exactly one payload and commit.

For every rejected or exact retry:
- Rows, revision and journal are unchanged.
- An exact retry returns the original commit; conflicting reuse is rejected.

For every snapshot at revision r:
- changes_after(r) contains only later commits in increasing revision order.
- A future revision is an error, not silently truncated.

The exhaustive Rust test covers 80 candidate transfers squared (6,400
two-request histories), including invalid indices, zero amounts, and overdrafts.
It compares with an independent array oracle and checks replay.
Other tests exercise concurrent duplicate submissions, cursor boundaries,
independent actor state, malformed replay and the finite history limit.
This is bounded executable checking, not a formal proof or crash model.
Future formal work should model publication, cancellation and recovery
separately and establish linearizability under an explicit failure model.
