# JSON-lines protocol

Each non-empty input line is a command object. Each output line is `{ "ok": true, "result": ... }` or `{ "ok": false, "error": ... }`. A malformed line does not terminate the session.

`correct` accepts `request_id`, a strictly increasing `recorded_at`, an optional `expected_sequence`, and one correction per key. A correction contains `key`, `valid_from`, optional `valid_to`, arbitrary JSON `value`, optional `tombstone`, `reason`, and string attributes. Omitting `valid_to` means positive infinity. A group is rejected before journaling if any correction or snapshot condition fails.

`query` accepts `key`, `valid_at`, and `recorded_at`. `range` accepts `key`, `valid_from`, optional `valid_to`, and `recorded_at`. `diff` compares one valid instant at `left_recorded_at` and `right_recorded_at`, returning both audit roots and the commits which explain a changed value.

`join` connects two facts, one under `left_key` and one under `right_key`, at the same `valid_at` and the same `recorded_at`. `join_range` does the same over `valid_from`/optional `valid_to` and cuts the range at every boundary of both sides, so each returned segment is atomic on both sides. Both take `join: "inner"` or `join: "left"`. Inner keeps only segments where both sides are live facts; left keeps every segment where the left side is a live fact and reports a missing or tombstoned right side as `present: false` (`deleted: true` for a tombstone). The result always uses one snapshot generation and returns `generation`, `generation_root`, per-side audit `root`s, the introducing `row_id`/`sequence` of each side, the generation `snapshot_digest`, and the `left_rows`/`right_rows` identities that produced the answer.

`history` returns all row versions for a key; `changes` returns audit changes; `explain` follows a row's parent links. `verify` compares index and exhaustive reads at interval boundaries and validates row uniqueness, lineage, index coverage, and the receipt chain. `checkpoint` atomically writes a digest-bound snapshot; `reopen` reconstructs from checkpoint and committed journal frames.

For deterministic recovery demonstrations, `correct` may include `fault: "after_prepare"` or `fault: "after_commit_marker"`. The command reports an injected interruption. Reopening discards the former and applies the latter. Repeating a committed `request_id` with the same canonical operation returns its original receipt with `replayed: true`; different input is rejected.
