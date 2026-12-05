# JSON-lines protocol

Each non-empty input line is a command object. Each output line is `{ "ok": true, "result": ... }` or `{ "ok": false, "error": ... }`. A malformed line does not terminate the session.

`correct` accepts `request_id`, a strictly increasing `recorded_at`, an optional `expected_sequence`, and one correction per key. A correction contains `key`, `valid_from`, optional `valid_to`, arbitrary JSON `value`, optional `tombstone`, `reason`, and string attributes. Omitting `valid_to` means positive infinity. A group is rejected before journaling if any correction or snapshot condition fails.

`query` accepts `key`, `valid_at`, and `recorded_at`. `range` accepts `key`, `valid_from`, optional `valid_to`, and `recorded_at`. `diff` compares one valid instant at `left_recorded_at` and `right_recorded_at`, returning both audit roots and the commits which explain a changed value.

`history` returns all row versions for a key; `changes` returns audit changes; `explain` follows a row's parent links. `verify` compares index and exhaustive reads at interval boundaries and validates row uniqueness, lineage, index coverage, and the receipt chain. `checkpoint` atomically writes a digest-bound snapshot; `reopen` reconstructs from checkpoint and committed journal frames.

## Absence (invisibility) proofs

`proof` proves rows that exist. `absence_proof` proves that a key has **no live value** at one valid instant and one known recorded instant: `{"op":"absence_proof","key":"...","valid_at":N,"recorded_at":M}`. It returns a self-contained `intervalbank-absence-proof-v1` envelope (`audit.AbsenceProof`). The point must not be a live visible row; that case is rejected and belongs to `proof`.

The envelope binds the claim to three things:

- **The generation audit root** — `generation` is the ledger observation at `recorded_at` (the last receipt whose `recorded_at <= M`), and `generation_chain` is the hash chain from genesis to that root. `history_chain` is the contiguous extension to the producing tip, so every receipt that ever mentioned the key (including commits recorded after `M`) is covered.
- **The clamping adjacent intervals** — `predecessor` and `successor` are the full generation-view rows whose valid intervals immediately bracket `valid_at` in canonical order (`predecessor.valid.from <= valid_at < successor.valid.from` geometry after recomputation). `key_rows` is the complete ordered history of the key, and verification checks that it is exactly the set of row ids the embedded chains create/close for the key.
- **The classification** (`kind`), one of:
  - `never_written` — the key has no rows and no receipt change anywhere in the chain;
  - `tombstone` — the unique visible row at the point is a tombstone (`tombstone_row`);
  - `other_recorded_time` — a row covers `valid_at` in valid time but its recorded interval does not contain `recorded_at`; each entry in `alternatives` carries `recorded_status` of `future_recorded` (recorded from after the target time) or `closed_recorded` (recorded interval ended at/before the target);
  - `valid_gap` — the key exists in the generation view and its neighboring intervals clamp the point, but no interval covers it.

The whole envelope is sealed with `proof_digest` (canonical SHA-256 over the envelope with the digest blank), and `VerifyAbsenceProof` recomputes the seal, both chain proofs and their join, the row/receipt completeness and identity bindings, the neighbor geometry, and the classification. Verification needs no database or network.

To export a portable proof file, add `"proof_path":"/path/to/proof.json"` to the command (or use the CLI `intervalbank export-absence -data DIR -key K -valid-at V -recorded-at R -out proof.json`). It is verified offline with `intervalbank verify-absence proof.json` (exit 0/1, JSON response on stdout; add `--export export.json` to also cross-bind the proof to a digest-verified export envelope) or via `{"op":"verify_absence_proof","proof_path":"proof.json"}`. The same protocol op accepts an inline `"proof":{...}` envelope and an optional `"export_path":"export.json"`; when given, the proof is additionally bound to a digest-verified full export (`tx.VerifyAbsenceProofExport`): the proof's producing chain tip must equal the export audit root/sequence and the key rows must match the export exactly.

A proof is a fixed artifact sealed to the roots and evidence it was produced from. Commits made after export append new receipts and rows but never modify the proof file; the old envelope keeps verifying and its digest stays unchanged. It only binds to an export from the same producing generation — a later export has a different tip and the cross-binding is expected to fail while standalone verification still succeeds.

For deterministic recovery demonstrations, `correct` may include `fault: "after_prepare"` or `fault: "after_commit_marker"`. The command reports an injected interruption. Reopening discards the former and applies the latter. Repeating a committed `request_id` with the same canonical operation returns its original receipt with `replayed: true`; different input is rejected.
