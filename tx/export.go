package tx

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"intervalbank/audit"
	"intervalbank/index"
	"intervalbank/temporal"
	"intervalbank/write"
)

const exportFormat = "intervalbank-export-v1"

type ExportEnvelope struct {
	Format         string                   `json:"format"`
	CreatedUnixNS  int64                    `json:"created_unix_ns"`
	Sequence       uint64                   `json:"sequence"`
	LastRecordedAt int64                    `json:"last_recorded_at"`
	Rows           []temporal.Row           `json:"rows"`
	Ledger         audit.Ledger             `json:"ledger"`
	Requests       map[string]RequestRecord `json:"requests"`
	Deferred       map[string]DeferredGroup `json:"deferred,omitempty"`
	AuditRoot      string                   `json:"audit_root"`
	SnapshotDigest string                   `json:"snapshot_digest"`
	EnvelopeDigest string                   `json:"envelope_digest"`
}

func (db *Database) Export(path string) (ExportEnvelope, error) {
	db.mu.RLock()
	state := db.state.Clone()
	db.mu.RUnlock()
	snapshotDigest, err := audit.SnapshotDigest(state.Rows, state.Ledger.Root(), state.Sequence)
	if err != nil {
		return ExportEnvelope{}, err
	}
	envelope := ExportEnvelope{
		Format: exportFormat, CreatedUnixNS: time.Now().UnixNano(), Sequence: state.Sequence,
		LastRecordedAt: state.LastRecordedAt, Rows: state.Rows, Ledger: state.Ledger,
		Requests: state.Requests, Deferred: state.Deferred, AuditRoot: state.Ledger.Root(), SnapshotDigest: snapshotDigest,
	}
	digest, err := exportDigest(envelope)
	if err != nil {
		return ExportEnvelope{}, err
	}
	envelope.EnvelopeDigest = digest
	encoded, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return ExportEnvelope{}, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return ExportEnvelope{}, err
	}
	temporary := path + ".tmp"
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return ExportEnvelope{}, err
	}
	if _, err := file.Write(append(encoded, '\n')); err != nil {
		file.Close()
		return ExportEnvelope{}, err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return ExportEnvelope{}, err
	}
	if err := file.Close(); err != nil {
		return ExportEnvelope{}, err
	}
	if err := os.Rename(temporary, path); err != nil {
		return ExportEnvelope{}, err
	}
	return cloneExport(envelope), nil
}

func ReadExport(path string) (ExportEnvelope, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return ExportEnvelope{}, err
	}
	var envelope ExportEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return ExportEnvelope{}, fmt.Errorf("decode export: %w", err)
	}
	if err := VerifyExport(envelope); err != nil {
		return ExportEnvelope{}, err
	}
	return cloneExport(envelope), nil
}

func VerifyExport(envelope ExportEnvelope) error {
	if envelope.Format != exportFormat {
		return fmt.Errorf("unsupported export format %q", envelope.Format)
	}
	if envelope.AuditRoot != envelope.Ledger.Root() || envelope.Sequence != envelope.Ledger.LastSequence() {
		return fmt.Errorf("export audit identity differs from ledger")
	}
	if err := write.ValidateRows(envelope.Rows); err != nil {
		return err
	}
	if err := envelope.Ledger.Validate(); err != nil {
		return err
	}
	if err := audit.ValidateLineage(envelope.Rows); err != nil {
		return err
	}
	snapshotDigest, err := audit.SnapshotDigest(envelope.Rows, envelope.AuditRoot, envelope.Sequence)
	if err != nil {
		return err
	}
	if snapshotDigest != envelope.SnapshotDigest {
		return fmt.Errorf("export snapshot digest mismatch")
	}
	digest, err := exportDigest(envelope)
	if err != nil {
		return err
	}
	if digest != envelope.EnvelopeDigest {
		return fmt.Errorf("export envelope digest mismatch")
	}
	idx, err := index.Build(envelope.Rows, envelope.Sequence)
	if err != nil {
		return err
	}
	if err := idx.ValidateAgainst(envelope.Rows); err != nil {
		return err
	}
	if err := validateDeferredRegistry(envelope.Deferred); err != nil {
		return err
	}
	return nil
}

// RestoreExport creates a new database from a verified export. It refuses to
// merge histories or overwrite any existing journal/checkpoint.
func RestoreExport(directory string, envelope ExportEnvelope) (*Database, error) {
	if err := VerifyExport(envelope); err != nil {
		return nil, err
	}
	if entries, err := os.ReadDir(directory); err == nil && len(entries) > 0 {
		return nil, fmt.Errorf("restore target %s is not empty", directory)
	} else if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return nil, err
	}
	state := DurableState{
		Format: checkpointFormat, Sequence: envelope.Sequence, LastRecordedAt: envelope.LastRecordedAt,
		Rows: temporal.CloneRows(envelope.Rows), Ledger: *envelope.Ledger.Clone(),
		Requests: cloneRequests(envelope.Requests), Deferred: cloneDeferred(envelope.Deferred),
	}
	if state.Deferred == nil {
		state.Deferred = make(map[string]DeferredGroup)
	}
	if _, err := writeCheckpoint(directory, state); err != nil {
		return nil, err
	}
	return Open(directory)
}

func exportDigest(envelope ExportEnvelope) (string, error) {
	copy := envelope
	copy.EnvelopeDigest = ""
	return audit.RequestDigest(copy)
}

func cloneExport(envelope ExportEnvelope) ExportEnvelope {
	out := envelope
	out.Rows = temporal.CloneRows(envelope.Rows)
	out.Ledger = *envelope.Ledger.Clone()
	out.Requests = cloneRequests(envelope.Requests)
	if envelope.Deferred != nil {
		out.Deferred = cloneDeferred(envelope.Deferred)
	}
	return out
}

type ExportSummary struct {
	Sequence       uint64   `json:"sequence"`
	AuditRoot      string   `json:"audit_root"`
	SnapshotDigest string   `json:"snapshot_digest"`
	Rows           int      `json:"rows"`
	Keys           []string `json:"keys"`
	Requests       int      `json:"requests"`
	DeferredGroups int      `json:"deferred_groups"`
	PendingGroups  int      `json:"pending_groups"`
}

func SummarizeExport(envelope ExportEnvelope) ExportSummary {
	keySet := make(map[string]struct{})
	for _, row := range envelope.Rows {
		keySet[row.Key] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	pending := 0
	for _, group := range envelope.Deferred {
		if group.Status == DeferredPending || group.Status == DeferredBlocked {
			pending++
		}
	}
	return ExportSummary{
		Sequence: envelope.Sequence, AuditRoot: envelope.AuditRoot, SnapshotDigest: envelope.SnapshotDigest,
		Rows: len(envelope.Rows), Keys: keys, Requests: len(envelope.Requests),
		DeferredGroups: len(envelope.Deferred), PendingGroups: pending,
	}
}
