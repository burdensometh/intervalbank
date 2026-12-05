package tx

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"intervalbank/audit"
	"intervalbank/query"
	"intervalbank/temporal"
)

// legacyMigrationState builds a self-consistent DurableState exactly as the
// pre-migration (v2) code would have stored it: key strings are raw logical
// bytes (including NUL and a literal "b64:" prefix), and the audit receipt
// chain commits to those raw strings.
func kmigLegacyState(t *testing.T, rawKeys []string) DurableState {
	t.Helper()
	const recordedAt int64 = 100
	var rows []temporal.Row
	var changes []audit.Change
	for ordinal, rawKey := range rawKeys {
		valid := temporal.MustInterval(0, temporal.Finite(100))
		row := temporal.Row{
			ID:          temporal.StableRowID(rawKey, valid, recordedAt, 1, ordinal),
			Key:         rawKey,
			Valid:       valid,
			Recorded:    temporal.MustInterval(recordedAt, temporal.Infinity()),
			Value:       temporal.MustValue(`{"v":1}`),
			Sequence:    1,
			Transaction: "legacy-tx",
			RequestID:   "legacy-import",
			Reason:      "legacy",
		}
		if err := row.Validate(); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
		changes = append(changes, audit.Change{
			Key: rawKey, ValidFrom: 0, ValidTo: temporal.Finite(100),
			Reason: "legacy-v1-import", Created: []string{row.ID},
		})
	}
	receipt, err := audit.BuildReceipt(audit.GenesisRoot, 1, "legacy-tx", "legacy-import", "digest-legacy", recordedAt, changes, len(rows), false)
	if err != nil {
		t.Fatal(err)
	}
	ledger := audit.NewLedger()
	if err := ledger.Append(receipt); err != nil {
		t.Fatal(err)
	}
	result := Result{
		Sequence: 1, Transaction: "legacy-tx", RequestID: "legacy-import",
		RequestDigest: "digest-legacy", RecordedAt: recordedAt,
		AuditRoot: receipt.Root, Changes: receipt.Changes, RowCount: len(rows),
	}
	return DurableState{
		Format:         checkpointFormatV2,
		Sequence:       1,
		LastRecordedAt: recordedAt,
		Rows:           rows,
		Ledger:         *ledger,
		Requests:       map[string]RequestRecord{"legacy-import": {Digest: "digest-legacy", Result: result}},
	}
}

func kmigAssertKeysResolve(t *testing.T, db *Database, rawKeys []string) {
	t.Helper()
	for _, raw := range rawKeys {
		canonical := temporal.LegacyCanonicalKey(raw)
		present := false
		for _, row := range db.state.Rows {
			if row.Key == canonical {
				present = true
			}
		}
		if !present {
			t.Fatalf("legacy key %q did not migrate to canonical %q; have %d rows", raw, canonical, len(db.state.Rows))
		}
		result, err := query.Point(db.Snapshot(), canonical, 50, 100)
		if err != nil {
			t.Fatalf("indexed query for migrated key %q: %v", canonical, err)
		}
		if !result.Found || result.Row == nil || result.Row.Key != canonical {
			t.Fatalf("migrated key %q not resolvable through index: %#v", canonical, result)
		}
		reference, err := query.PointReference(db.state.Rows, &db.state.Ledger, db.state.Sequence, canonical, 50, 100)
		if err != nil {
			t.Fatalf("reference query for migrated key %q: %v", canonical, err)
		}
		if !reference.Found {
			t.Fatalf("exhaustive query for migrated key %q missed", canonical)
		}
	}
	validation := db.Validate()
	if !validation.Healthy {
		t.Fatalf("migrated state is not healthy: %s", strings.Join(validation.Problems, "; "))
	}
	if err := db.state.Ledger.Validate(); err != nil {
		t.Fatalf("re-chained legacy ledger invalid: %v", err)
	}
}

func kmigWriteV2Checkpoint(t *testing.T, dir string, state DurableState) {
	t.Helper()
	digest, err := audit.RequestDigest(state)
	if err != nil {
		t.Fatal(err)
	}
	envelope := checkpointEnvelope{Format: checkpointFormatV2, State: state, Digest: digest}
	data, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "checkpoint.json"), append(data, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestKMigOpenV2CheckpointWithSpecialKeys(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bank")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	rawKeys := []string{"price/A", "b64:legacy", "k\x00nul"}
	state := kmigLegacyState(t, rawKeys)
	kmigWriteV2Checkpoint(t, dir, state)

	db, err := Open(dir)
	if err != nil {
		t.Fatalf("Open legacy v2 checkpoint: %v", err)
	}
	if db.state.Format != checkpointFormat {
		t.Fatalf("in-memory format not upgraded to %q: %q", checkpointFormat, db.state.Format)
	}
	kmigAssertKeysResolve(t, db, rawKeys)

	// A new checkpoint is written in the v3 generation; reopening must keep
	// the same canonical identities and chain.
	if _, err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen after upgraded checkpoint: %v", err)
	}
	if reopened.state.Format != checkpointFormat {
		t.Fatalf("reopened format = %q", reopened.state.Format)
	}
	kmigAssertKeysResolve(t, reopened, rawKeys)

	data, err := os.ReadFile(filepath.Join(dir, "checkpoint.json"))
	if err != nil {
		t.Fatal(err)
	}
	var envelope checkpointEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Format != checkpointFormat {
		t.Fatalf("checkpoint file still uses %q", envelope.Format)
	}
}

func TestKMigOpenV2JournalFrames(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bank")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	rawKeys := []string{"plain", "b64:journal", "j\x00x"}
	state := kmigLegacyState(t, rawKeys)
	requestResult := state.Requests["legacy-import"].Result
	transaction := "legacy-tx"
	prepare := journalLine{
		Format: journalFormatV2, Kind: "prepare", Transaction: transaction, Sequence: 1,
		State: &state, Result: &requestResult,
	}
	hash, err := prepareHash(prepare)
	if err != nil {
		t.Fatal(err)
	}
	prepare.PrepareHash = hash
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	if err := encoder.Encode(prepare); err != nil {
		t.Fatal(err)
	}
	commit := journalLine{
		Format: journalFormatV2, Kind: "commit", Transaction: transaction, Sequence: 1, PrepareHash: hash,
	}
	if err := encoder.Encode(commit); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "journal.jsonl"), buffer.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	db, err := Open(dir)
	if err != nil {
		t.Fatalf("Open legacy v2 journal: %v", err)
	}
	if db.state.Sequence != 1 || len(db.state.Rows) != len(rawKeys) {
		t.Fatalf("legacy journal frame not recovered: seq=%d rows=%d", db.state.Sequence, len(db.state.Rows))
	}
	kmigAssertKeysResolve(t, db, rawKeys)

	// Journal inspection still understands the mixed-generation file.
	report, err := db.InspectJournal()
	if err != nil {
		t.Fatal(err)
	}
	if report.CommittedFrames != 1 || report.ValidLines != 2 {
		t.Fatalf("unexpected journal report: %#v", report)
	}
}

func TestKMigPlainLegacyKeysKeepAuditRoots(t *testing.T) {
	// For ordinary printable keys the legacy canonical rule is identity, so
	// migration must not alter any receipt root.
	dir := filepath.Join(t.TempDir(), "bank")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	state := kmigLegacyState(t, []string{"price/A", "status/B"})
	originalRoot := state.Ledger.Root()
	kmigWriteV2Checkpoint(t, dir, state)

	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if db.state.Ledger.Root() != originalRoot {
		t.Fatalf("plain-key migration changed audit root: %s -> %s", originalRoot, db.state.Ledger.Root())
	}
}

func TestKMigRestoreLegacyV1ExportKeys(t *testing.T) {
	// A genuine pre-migration export (format intervalbank-export-v1) carries
	// raw key strings, including a literal "b64:" prefix and a NUL byte.
	rawKeys := []string{"price/A", "b64:export", "e\x00nul"}
	state := kmigLegacyState(t, rawKeys)
	snapshotDigest, err := audit.SnapshotDigest(state.Rows, state.Ledger.Root(), state.Sequence)
	if err != nil {
		t.Fatal(err)
	}
	envelope := ExportEnvelope{
		Format:         exportFormatV1,
		Sequence:       state.Sequence,
		LastRecordedAt: state.LastRecordedAt,
		Rows:           state.Rows,
		Ledger:         state.Ledger,
		Requests:       state.Requests,
		AuditRoot:      state.Ledger.Root(),
		SnapshotDigest: snapshotDigest,
	}
	envelopeDigest, err := exportDigest(envelope)
	if err != nil {
		t.Fatal(err)
	}
	envelope.EnvelopeDigest = envelopeDigest
	if err := VerifyExport(envelope); err != nil {
		t.Fatalf("legacy v1 export should verify before migration: %v", err)
	}

	restoreDir := filepath.Join(t.TempDir(), "restored")
	db, err := RestoreExport(restoreDir, envelope)
	if err != nil {
		t.Fatalf("RestoreExport legacy v1: %v", err)
	}
	kmigAssertKeysResolve(t, db, rawKeys)

	// The restored checkpoint is a current-generation file and reopens cleanly.
	reopened, err := Open(restoreDir)
	if err != nil {
		t.Fatal(err)
	}
	kmigAssertKeysResolve(t, reopened, rawKeys)
}
