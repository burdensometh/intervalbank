# JSON-lines protocol

Each non-empty input line is a command object. Each output line is `{ "ok": true, "result": ... }` or `{ "ok": false, "error": ... }`. A malformed line does not terminate the session.

`correct` accepts `request_id`, a strictly increasing `recorded_at`, an optional `expected_sequence`, and one correction per key. A correction contains `key`, `valid_from`, optional `valid_to`, arbitrary JSON `value`, optional `tombstone`, `reason`, string attributes, and an optional `precondition`. Omitting `valid_to` means positive infinity. A group is rejected before journaling if any correction or snapshot condition fails.

### Preconditions

Each correction may carry one optional `precondition` guard. The two expectations are mutually exclusive; sending both is a malformed request.

- `{"expected_row_id": "<id>"}` requires that the row with this identity is still current and overlaps the correction's valid interval. Bind this to the `id` returned by `query`, `range`, or `history`.
- `{"expect_missing": true}` requires that the key has no current row (including tombstone fragments) overlapping the correction's valid interval.

Every guard in the group is evaluated against the same committed snapshot while the write lock is held, before any journal frame is appended. If any guard fails, the whole group has no business effect: no sequence is consumed, no frame is written, and the error is a `ConflictError` naming the failing `key`, the guard kind (`row_identity` or `missing`), the expected identity, and the actual current row IDs. A retry can only proceed with a freshly observed identity under a new `request_id`; the rejected request never bound the old one.

The precondition is part of the canonical request input, so it is covered by the request digest. Reusing a `request_id` with a different guard is rejected like any other input change; replaying the identical request returns the original receipt with `replayed: true` without re-evaluating the guard.

`query` accepts `key`, `valid_at`, and `recorded_at`. `range` accepts `key`, `valid_from`, optional `valid_to`, and `recorded_at`. `diff` compares one valid instant at `left_recorded_at` and `right_recorded_at`, returning both audit roots and the commits which explain a changed value.

`history` returns all row versions for a key; `changes` returns audit changes; `explain` follows a row's parent links. `verify` compares index and exhaustive reads at interval boundaries and validates row uniqueness, lineage, index coverage, and the receipt chain. `checkpoint` atomically writes a digest-bound snapshot; `reopen` reconstructs from checkpoint and committed journal frames.

For deterministic recovery demonstrations, `correct` may include `fault: "after_prepare"` or `fault: "after_commit_marker"`. The command reports an injected interruption. Reopening discards the former and applies the latter. Repeating a committed `request_id` with the same canonical operation returns its original receipt with `replayed: true`; different input is rejected.
