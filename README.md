# IntervalBank

IntervalBank is a compact Go bitemporal relation engine. Each fact has an independent business-valid interval and database-record interval. Retroactive corrections split intersecting current rows while keeping the view that an earlier reader observed. A grouped correction publishes several keys at one record time and one commit sequence. An append-only prepare/commit journal, checkpoints, request idempotency, and a hash-chained audit ledger make interrupted operations reproducible.

The executable consumes one JSON object per line and emits one JSON receipt per line:

```sh
go run ./cmd/intervalbank -data ./var/demo < examples/session.jsonl
```

Important operations are `correct`, `query`, `range`, `diff`, `history`, `verify`, `checkpoint`, `load_v1`, and `stats`. Intervals use signed integer instants and are half-open: `[from,to)`. Omit `to` for infinity. `recorded_at` must increase across new commits; retries with the same `request_id` and identical canonical input return the original receipt.

`proof` binds an existing row to its ancestry, introducing receipt, and chain; `absence_proof` proves a key is invisible at a `(valid_at, recorded_at)` point with the bracketing adjacent intervals and the generation audit root, distinguishing `never_written`, `tombstone`, `other_recorded_time`, and `valid_gap`. Proof files are digest-sealed and verify offline (`intervalbank verify-absence proof.json`); later commits never rewrite an exported proof.

The engine uses two independent read paths. Normal reads use the per-key interval index. `verify` and tests compare that path with an exhaustive evaluator which never asks the index for candidates. The journal supports deterministic interruptions after the durable prepare or commit marker; reopening applies only complete committed frames.

Production packages are deliberately separated by responsibility:

- `temporal`: interval algebra, row identity, canonical values, and legacy formats.
- `write`: correction planning, fragment splitting, and coalescing.
- `index`: candidate lookup and conflict summaries.
- `query`: indexed reads, range reads, differences, and exhaustive reference reads.
- `tx`: grouped commit, journal recovery, idempotency, and checkpoints.
- `audit`: chained receipts, lineage, invariant reports, row proofs, and digest-sealed absence proofs with offline verification.
- `engine`: stable operations and JSON-lines protocol.

Run `go test ./...` for the native suite. `examples/session.jsonl` demonstrates two recorded views of the same valid instant. `examples/legacy-v1.json` is emitted by the real v1 encoder exercised by the tests and migration command.
