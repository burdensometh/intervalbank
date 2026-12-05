# IntervalBank

IntervalBank is a compact Go bitemporal relation engine. Each fact has an independent business-valid interval and database-record interval. Retroactive corrections split intersecting current rows while keeping the view that an earlier reader observed. A grouped correction publishes several keys at one record time and one commit sequence. An append-only prepare/commit journal, checkpoints, request idempotency, and a hash-chained audit ledger make interrupted operations reproducible.

The executable consumes one JSON object per line and emits one JSON receipt per line:

```sh
go run ./cmd/intervalbank -data ./var/demo < examples/session.jsonl
```

Important operations are `correct`, `query`, `range`, `diff`, `history`, `verify`, `checkpoint`, `load_v1`, and `stats`. Intervals use signed integer instants and are half-open: `[from,to)`. Omit `to` for infinity. `recorded_at` must increase across new commits; retries with the same `request_id` and identical canonical input return the original receipt.

`branch` captures a named in-session snapshot and `plan_merge` runs a three-way comparison against a common base. Disjoint left/right changes are integrated automatically and identical overlapping edits converge; same-key intervals changed differently on both branches are returned as atomic conflict segments with stable ids. `merge` commits the result as one record time and one audit receipt, taking an explicit left/right adjudication per conflict — an unadjudicated merge fails before journaling and has zero effect. Each merged row keeps the branch it came from in `branch_source`, and replaying a merge request id returns the original receipt without a second commit. See `docs/protocol.md` for the full contract.

The engine uses two independent read paths. Normal reads use the per-key interval index. `verify` and tests compare that path with an exhaustive evaluator which never asks the index for candidates. The journal supports deterministic interruptions after the durable prepare or commit marker; reopening applies only complete committed frames.

Production packages are deliberately separated by responsibility:

- `temporal`: interval algebra, row identity, canonical values, and legacy formats.
- `write`: correction planning, fragment splitting, and coalescing.
- `index`: candidate lookup and conflict summaries.
- `query`: indexed reads, range reads, differences, and exhaustive reference reads.
- `tx`: grouped commit, journal recovery, idempotency, and checkpoints.
- `audit`: chained receipts, lineage, and invariant reports.
- `engine`: stable operations and JSON-lines protocol.

Run `go test ./...` for the native suite. `examples/session.jsonl` demonstrates two recorded views of the same valid instant. `examples/legacy-v1.json` is emitted by the real v1 encoder exercised by the tests and migration command.
