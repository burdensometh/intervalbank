# JSON-lines protocol

Each non-empty input line is a command object. Each output line is `{ "ok": true, "result": ... }` or `{ "ok": false, "error": ... }`. A malformed line does not terminate the session.

`correct` accepts `request_id`, a strictly increasing `recorded_at`, an optional `expected_sequence`, and one correction per key. A correction contains `key`, `valid_from`, optional `valid_to`, arbitrary JSON `value`, optional `tombstone`, `reason`, and string attributes. Omitting `valid_to` means positive infinity. A group is rejected before journaling if any correction or snapshot condition fails.

`query` accepts `key`, `valid_at`, and `recorded_at`. `range` accepts `key`, `valid_from`, optional `valid_to`, and `recorded_at`. `diff` compares one valid instant at `left_recorded_at` and `right_recorded_at`, returning both audit roots and the commits which explain a changed value.

`history` returns all row versions for a key; `changes` returns audit changes; `explain` follows a row's parent links. `verify` compares index and exhaustive reads at interval boundaries and validates row uniqueness, lineage, index coverage, and the receipt chain. `checkpoint` atomically writes a digest-bound snapshot; `reopen` reconstructs from checkpoint and committed journal frames.

For deterministic recovery demonstrations, `correct` may include `fault: "after_prepare"` or `fault: "after_commit_marker"`. The command reports an injected interruption. Reopening discards the former and applies the latter. Repeating a committed `request_id` with the same canonical operation returns its original receipt with `replayed: true`; different input is rejected.

## Three-way branch merge

`branch` captures an in-session named snapshot of the current state (`branch_name`); `branches` lists the captured names. Snapshots carry their sequence and audit root, so a merge can prove that all three participants share a common base.

`plan_merge` takes `base_name`, `left_name`, and `right_name` and performs a pure three-way comparison. The union of each key's valid intervals is partitioned into atomic pieces and every piece is classified independently:

- a piece changed on only one branch is an automatic segment tagged with that branch;
- a piece changed identically on both branches converges and is tagged `both`;
- a piece changed differently on both branches is returned as a conflict with a stable `id`, the exact interval, and both contender values/tombstones.

Disjoint changes never conflict. Planning writes nothing.

`merge` commits the merge with `request_id`, a single `recorded_at`, the three branch names, and an optional `resolutions` list. Each resolution is `{ "conflict_id": ..., "side": "left" | "right" }` and adjudicates exactly one atomic conflict segment. If any conflict remains unresolved the request fails before the journal is touched, so an unadjudicated merge has zero effect and publishes no receipt. A successful merge publishes exactly one record time and one audit receipt covering every touched key. Each new current row records its origin in `branch_source` (`base`, `left`, `right`, or `both`); adjacent differently-sourced segments are never coalesced, so per-segment provenance survives. Replaying the same merge `request_id` with identical input returns the original receipt with `replayed: true` and does not create a second commit. If the receiving database has moved on any touched key since the base, the merge is refused with no effect and the caller must rebase.
