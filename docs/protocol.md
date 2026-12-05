# JSON-lines protocol

Each non-empty input line is a command object. Each output line is `{ "ok": true, "result": ... }` or `{ "ok": false, "error": ... }`. A malformed line does not terminate the session.

`correct` accepts `request_id`, a strictly increasing `recorded_at`, an optional `expected_sequence`, and one correction per key. A correction contains `key`, `valid_from`, optional `valid_to`, arbitrary JSON `value`, optional `tombstone`, `reason`, and string attributes. Omitting `valid_to` means positive infinity. A group is rejected before journaling if any correction or snapshot condition fails.

`query` accepts `key`, `valid_at`, and `recorded_at`. `range` accepts `key`, `valid_from`, optional `valid_to`, and `recorded_at`. `diff` compares one valid instant at `left_recorded_at` and `right_recorded_at`, returning both audit roots and the commits which explain a changed value.

`history` returns all row versions for a key; `changes` returns audit changes; `explain` follows a row's parent links. `verify` compares index and exhaustive reads at interval boundaries and validates row uniqueness, lineage, index coverage, and the receipt chain. `checkpoint` atomically writes a digest-bound snapshot; `reopen` reconstructs from checkpoint and committed journal frames.

For deterministic recovery demonstrations, `correct` may include `fault: "after_prepare"` or `fault: "after_commit_marker"`. The command reports an injected interruption. Reopening discards the former and applies the latter. Repeating a committed `request_id` with the same canonical operation returns its original receipt with `replayed: true`; different input is rejected.

## `load_v1` legacy import and backfill

`load_v1` reads a v1 envelope (`{"format":"intervalbank-v1","rows":[...]}`; v1 endpoints were inclusive and `MaxInt64` meant an open end) and converts each row to the engine's half-open interval model while preserving the original `valid_from`/`valid_through` business interval and the original `recorded_at` as the row's recorded-time start (open recorded end).

- Into an **empty** bank with only `path` and `request_id`, the original sequence-one install path is used (one receipt, stable legacy identities).
- Into a bank that already has committed history, the import becomes a **resumable backfill**. Rows are split into deterministic batches (`batch_size`, default 256; aliases `chunk_size`, `batch_rows`), and every batch is its own prepare/commit journal frame, audit receipt (kind `legacy_v1_backfill`, chained from the current root), and request-registry entry (`<import_id>#batch-000000`). The migration commit clock (`recorded_at`, default one after the last receipt time) is monotonic; the preserved legacy record times live on the rows and drive all bitemporal reads.

Conflict detection compares each legacy row with every committed row of the same key: a conflict exists when the valid intervals **and** the recorded intervals overlap, i.e. the two rows would be simultaneously authoritative at the same double time point `(valid_at, recorded_at)`. Existing committed authority is never modified or closed by a backfill.

Conflict handling is selected with `conflict_policy` (aliases `conflict`, `on_conflict`, `conflict_mode`):

- `reject` (default): the whole import is refused before any batch is journaled when any conflict exists. The error is a structured conflict set (also returned as a typed `LegacyConflictError` by the Go API); the bank is unchanged.
- `skip_keys` (aliases `skip`, `skip_key`, `per_key`): every legacy row of a conflicting key is excluded and the remaining keys are imported. The report lists each skipped key with its conflicts and reason.

The caller may supply an explicit per-key decision map `key_policies` (aliases `per_key_policies`, `key_policy`, `per_key`): `{"price/A":"skip"}` removes that key regardless of the global policy; `{"price/A":"reject"}` makes a conflict on that key fatal even under `skip_keys`.

Resilience and idempotency:

- Progress is recorded in a durable import job (`import_id`, defaulting to `request_id`; alias `job_id`) stored inside every committed journal frame and checkpoint. Re-running the same command after `reopen` (or in a new process) skips batches whose request is already committed and continues from the first pending batch.
- A same-file digest submitted under a different `import_id` adopts the completed/in-progress job instead of starting a second import, so duplicate files never create duplicate rows. Repeating a completed job returns `replayed: true` with the same sequences and audit root.
- `fault: "after_prepare"` / `fault: "after_commit_marker"` plus optional `fault_batch` (1-based; 0 = first pending batch) injects the same interruption contract as `correct`. A prepare-only batch is discarded on reopen and redone with the same deterministic identity; a post-commit-marker batch is recovered and then skipped.
- `max_batches` stops after N newly committed batches with a `status:"in_progress"` progress report (no error); re-invoking resumes.
- Batch commits re-run the bitemporal uniqueness guard against the freshest state under the database lock, so live `correct` writes interleaved with the backfill cannot produce overlapping rows or a broken receipt chain; a late collision rejects the pending batch without journaling it.

The result is a `BackfillReport` with `status`, `total_rows`/`accepted_rows`/`imported_rows`/`skipped_rows`, `total_batches`/`completed_batches`, `sequences`, `audit_root`, `resumed`/`replayed`/`interrupted`, `conflicts`, `skipped_keys`, and per-batch results.
