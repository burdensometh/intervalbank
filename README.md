# IntervalBank

IntervalBank is a compact Go bitemporal relation engine. Each fact has an independent business-valid interval and database-record interval. Retroactive corrections split intersecting current rows while keeping the view that an earlier reader observed. A grouped correction publishes several keys at one record time and one commit sequence. An append-only prepare/commit journal, checkpoints, request idempotency, and a hash-chained audit ledger make interrupted operations reproducible.

The executable consumes one JSON object per line and emits one JSON receipt per line:

```sh
go run ./cmd/intervalbank -data ./var/demo < examples/session.jsonl
```

Important operations are `correct`, `query`, `range`, `diff`, `history`, `changes`, `keys`, `verify`, `checkpoint`, `load_v1`, and `stats`. Intervals use signed integer instants and are half-open: `[from,to)`. Omit `to` for infinity. `recorded_at` must increase across new commits; retries with the same `request_id` and identical canonical input return the original receipt.

Keys are binary-safe: ordinary printable keys keep their exact string encoding and ordering, while keys containing NUL or non-UTF-8 bytes and keys literally prefixed with `b64:` use an unambiguous `b64:` + unpadded URL-base64 canonical form, sort and prefix-filter by raw bytes, and survive checkpoint, journal, audit, export, and v1 import/upgrade without splitting identity. See `docs/protocol.md` for the wire and migration contract.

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
