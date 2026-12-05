# JSON-lines protocol

Each non-empty input line is a command object. Each output line is `{ "ok": true, "result": ... }` or `{ "ok": false, "error": ... }`. A malformed line does not terminate the session.

`correct` accepts `request_id`, a strictly increasing `recorded_at`, an optional `expected_sequence`, and one correction per key. A correction contains `key`, `valid_from`, optional `valid_to`, arbitrary JSON `value`, optional `tombstone`, `reason`, and string attributes. Omitting `valid_to` means positive infinity. A group is rejected before journaling if any correction or snapshot condition fails.

`query` accepts `key`, `valid_at`, and `recorded_at`. `range` accepts `key`, `valid_from`, optional `valid_to`, and `recorded_at`. `diff` compares one valid instant at `left_recorded_at` and `right_recorded_at`, returning both audit roots and the commits which explain a changed value.

`history` returns all row versions for a key; `changes` returns audit changes; `explain` follows a row's parent links. `verify` compares index and exhaustive reads at interval boundaries and validates row uniqueness, lineage, index coverage, and the receipt chain. `checkpoint` atomically writes a digest-bound snapshot; `reopen` reconstructs from checkpoint and committed journal frames.

For deterministic recovery demonstrations, `correct` may include `fault: "after_prepare"` or `fault: "after_commit_marker"`. The command reports an injected interruption. Reopening discards the former and applies the latter. Repeating a committed `request_id` with the same canonical operation returns its original receipt with `replayed: true`; different input is rejected.

## Deferred corrections

A deferred correction group is registered with `register_deferred` and cannot become a published fact before its maturity instant. It carries `request_id`, the original `applied_at`, a strictly later `matures_at`, and the same grouped `corrections` shape as `correct`; every correction must target at least one current row. Registration writes no fact row and does not move the ledger sequence or audit root: until activation the group is invisible to `query`, `range`, `history`, `changes`, proofs, and the fact rows/ledger of an export. The current rows it expects to replace are captured as conditions at registration time.

`process_deferred` (with `now`) is the scheduler pass. Every pending group with `matures_at <= now` is resolved once:

- if the observed old-row value still holds over the requested interval, the group is activated through the normal grouped commit pipeline at a publication `recorded_at` chosen by the engine (strictly increasing and after the last commit). It becomes visible from that publication instant, while the original `applied_at` stays on the group and remains queryable via `deferred_status`.
- if the current record has changed so the old-row condition no longer holds, the whole group is parked with status `blocked` and a `block_reason`, and performs no write. A blocked group is explicit pending work: it can be cancelled, or deliberately published with `activate_deferred` once the caller accepts the current state.

`cancel_deferred` terminally revokes a pending or blocked group. Cancel and activation are mutually exclusive: exactly one terminal state is reachable, and a terminal group rejects the other operation. Repeating `process_deferred` (including across `reopen`) never writes a group twice; only pending groups are considered. Registry-only changes (register, cancel, block) are durable prepare/commit journal frames that keep the ledger sequence unchanged, distinguished from correction commits by a frame `operation` and ordered by a monotonic frame nonce so checkpoints interleave correctly.

`deferred_status` reports one group by its registration `request_id`, and `deferred_registry` lists all groups in a stable order. The deferred registry is carried separately in exports and checkpoints; pending/blocked groups never appear among fact rows. For deterministic crash tests, the engine exposes scheduler-level `after_prepare`/`after_commit_marker` faults; reopening discards a prepare-only activation and recovers a committed one without duplicating it.
