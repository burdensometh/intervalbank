# IntervalBank

IntervalBank is a compact Go bitemporal relation engine. Each fact has an independent business-valid interval and database-record interval. Retroactive corrections split intersecting current rows while keeping the view that an earlier reader observed. A grouped correction publishes several keys at one record time and one commit sequence. An append-only prepare/commit journal, checkpoints, request idempotency, and a hash-chained audit ledger make interrupted operations reproducible.

The executable consumes one JSON object per line and emits one JSON receipt per line:

```sh
go run ./cmd/intervalbank -data ./var/demo < examples/session.jsonl
```

Important operations are `correct`, `query`, `range`, `diff`, `history`, `verify`, `checkpoint`, `load_v1`, `export`, `export_v2`, `verify_v2`, `migrate_v1_to_v2`, and `restore_v2`. Intervals use signed integer instants and are half-open: `[from,to)`. Omit `to` for infinity. `recorded_at` must increase across new commits; retries with the same `request_id` and identical canonical input return the original receipt.

Exports have two formats. `export` writes the original single-file `intervalbank-export-v1` envelope (all rows, the ledger, and the request table are rewritten each generation), still fully readable and restorable. `export_v2` writes the incrementally verifiable `intervalbank-export-v2` chunked bundle: content-addressed blocks under `chunks/<ab>/<sha256>.json` (one block per row-key partition, per audit receipt, and per request record), sealed chained root manifests under `manifests/`, and a sealed atomic `root.json` pointer. Equal blocks are reused across generations; a new generation writes only changed blocks and its new root manifest. `verify_v2` and `RestoreV2` fail closed on a missing block, a hash-wrong block, or a stale/spliced manifest chain before recovery. `MigrateExportV1ToV2` converts a verified v1 export into a v2 bundle; the restored database reproduces the original queries, idempotency receipts, and audit chain item by item (covered by `tx/export_v2_test.go`). The `cmd/intervalbank` binary also exposes `export-v2`, `verify-v2`, `migrate-v1`, `migrate-legacy-v1`, and `restore-v2` subcommands.

The engine uses two independent read paths. Normal reads use the per-key interval index. `verify` and tests compare that path with an exhaustive evaluator which never asks the index for candidates. The journal supports deterministic interruptions after the durable prepare or commit marker; reopening applies only complete committed frames.

Production packages are deliberately separated by responsibility:

- `temporal`: interval algebra, row identity, canonical values, and legacy formats.
- `write`: correction planning, fragment splitting, and coalescing.
- `index`: candidate lookup and conflict summaries.
- `query`: indexed reads, range reads, differences, and exhaustive reference reads.
- `tx`: grouped commit, journal recovery, idempotency, checkpoints, and digest-bound v1/v2 exports.
- `audit`: chained receipts, lineage, and invariant reports.
- `engine`: stable operations and JSON-lines protocol.

Run `go test ./...` for the native suite. `examples/session.jsonl` demonstrates two recorded views of the same valid instant. `examples/legacy-v1.json` is emitted by the real v1 encoder exercised by the tests and migration command.
