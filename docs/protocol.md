# JSON-lines protocol

Each non-empty input line is a command object. Each output line is `{ "ok": true, "result": ... }` or `{ "ok": false, "error": ... }`. A malformed line does not terminate the session.

## Keys and binary safety

A key is an arbitrary sequence of raw bytes. On the wire and in durable JSON files a key is represented by its **canonical encoded string** (`temporal.Key.Encode`):

- Printable ASCII bytes (`0x20`–`0x7e`) that do not start with `b64:` are emitted verbatim. Ordinary keys such as `price/A` therefore have exactly the same encoding, byte order, and query results as before the migration.
- Any key containing a NUL byte, a non-UTF-8 byte, a control character, or whose raw bytes literally begin with `b64:` is emitted as `b64:` followed by unpadded URL-safe base64 (`base64.RawURLEncoding`) of the raw bytes. A raw key that itself starts with `b64:` is wrapped once more, so the marker is unambiguous and every key round-trips through `ParseKey`.
- Keys are ordered and prefix-filtered by their **original raw bytes**, never by the lexical order of their `b64:` wire form. All row, index, receipt, stats, and listing sorts use the raw-byte comparator.

Every key field accepted by the protocol (`key` on reads and `corrections[].key` on `correct`) is normalized through this codec at the boundary: a canonical `b64:` form and a JSON-escaped raw string (for example `"\u0000"`) that denote the same bytes converge on one identity. Malformed `b64:` payloads are rejected as a per-command error.

The `keys` operation lists the distinct canonical key encodings in raw-byte order. It accepts an optional `prefix` using the same wire codec (pass `b64:` + RawURL of the raw prefix; for the literal prefix bytes `b64:` use its double-wrapped form `b64:YjY0Og`) and returns only keys whose raw bytes carry that prefix, sorted by raw bytes.

Durable artifacts carry generation markers: new checkpoints and journal frames use `intervalbank-checkpoint-v3` / `intervalbank-journal-v3` (exports `intervalbank-export-v2`), while the pre-migration `...-v2` checkpoint/journal and `intervalbank-export-v1` files remain readable. Loading a legacy artifact treats its key strings as the raw old-model bytes (so a legacy key literally named `b64:…` keeps its identity), canonicalizes rows, audit changes, and request results, and re-derives the hash chain; ordinary keys are identity mappings and leave every audit root unchanged. The `load_v1` codec (`intervalbank-v1`) applies the same legacy raw-key rule. Mixed v2/v3 journal tails and checkpoints upgrade in place and never split a logical key into two identities.

`correct` accepts `request_id`, a strictly increasing `recorded_at`, an optional `expected_sequence`, and one correction per key. A correction contains `key`, `valid_from`, optional `valid_to`, arbitrary JSON `value`, optional `tombstone`, `reason`, and string attributes. Omitting `valid_to` means positive infinity. A group is rejected before journaling if any correction or snapshot condition fails.

`query` accepts `key`, `valid_at`, and `recorded_at`. `range` accepts `key`, `valid_from`, optional `valid_to`, and `recorded_at`. `diff` compares one valid instant at `left_recorded_at` and `right_recorded_at`, returning both audit roots and the commits which explain a changed value.

`history` returns all row versions for a key; `changes` returns audit changes; `explain` follows a row's parent links. `verify` compares index and exhaustive reads at interval boundaries and validates row uniqueness, lineage, index coverage, and the receipt chain. `checkpoint` atomically writes a digest-bound snapshot; `reopen` reconstructs from checkpoint and committed journal frames.

For deterministic recovery demonstrations, `correct` may include `fault: "after_prepare"` or `fault: "after_commit_marker"`. The command reports an injected interruption. Reopening discards the former and applies the latter. Repeating a committed `request_id` with the same canonical operation returns its original receipt with `replayed: true`; different input is rejected.
