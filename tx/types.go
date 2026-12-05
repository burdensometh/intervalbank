package tx

import (
	"fmt"

	"intervalbank/audit"
	"intervalbank/temporal"
	"intervalbank/write"
)

type FaultPoint string

const (
	FaultNone              FaultPoint = ""
	FaultAfterPrepare      FaultPoint = "after_prepare"
	FaultAfterCommitMarker FaultPoint = "after_commit_marker"
)

type GroupRequest struct {
	RequestID   string             `json:"request_id"`
	RecordedAt  int64              `json:"recorded_at"`
	Corrections []write.Correction `json:"corrections"`
	ExpectedSeq *uint64            `json:"expected_sequence,omitempty"`
	Fault       FaultPoint         `json:"fault,omitempty"`
}

func (r GroupRequest) Validate() error {
	if r.RequestID == "" {
		return fmt.Errorf("request_id is required")
	}
	if len(r.Corrections) == 0 {
		return fmt.Errorf("at least one correction is required")
	}
	seen := make(map[string]struct{}, len(r.Corrections))
	for idx, correction := range r.Corrections {
		if err := correction.Validate(); err != nil {
			return fmt.Errorf("correction %d: %w", idx, err)
		}
		if _, exists := seen[correction.Key]; exists {
			return fmt.Errorf("group contains more than one correction for key %q", correction.Key)
		}
		seen[correction.Key] = struct{}{}
	}
	if r.Fault != FaultNone && r.Fault != FaultAfterPrepare && r.Fault != FaultAfterCommitMarker {
		return fmt.Errorf("unknown fault point %q", r.Fault)
	}
	return nil
}

type Result struct {
	Sequence      uint64         `json:"sequence"`
	Transaction   string         `json:"transaction"`
	RequestID     string         `json:"request_id"`
	RequestDigest string         `json:"request_digest"`
	RecordedAt    int64          `json:"recorded_at"`
	AuditRoot     string         `json:"audit_root"`
	Changes       []audit.Change `json:"changes"`
	RowCount      int            `json:"row_count"`
	Replayed      bool           `json:"replayed,omitempty"`
}

func (r Result) Clone() Result {
	out := r
	out.Changes = make([]audit.Change, len(r.Changes))
	for idx, change := range r.Changes {
		out.Changes[idx] = change
		out.Changes[idx].Closed = append([]string(nil), change.Closed...)
		out.Changes[idx].Created = append([]string(nil), change.Created...)
	}
	return out
}

type RequestRecord struct {
	Digest string `json:"digest"`
	Result Result `json:"result"`
}

type DurableState struct {
	Format         string                   `json:"format"`
	Sequence       uint64                   `json:"sequence"`
	LastRecordedAt int64                    `json:"last_recorded_at"`
	Rows           []temporal.Row           `json:"rows"`
	Ledger         audit.Ledger             `json:"ledger"`
	Requests       map[string]RequestRecord `json:"requests"`
	// LegacyImports records resumable v1 backfill jobs keyed by stable import
	// identity. It travels inside every committed journal frame and checkpoint,
	// so progress survives interruption and reopen without a sidecar file.
	LegacyImports map[string]LegacyImportJob `json:"legacy_imports,omitempty"`
}

func (s DurableState) Clone() DurableState {
	out := s
	out.Rows = temporal.CloneRows(s.Rows)
	out.Ledger = *s.Ledger.Clone()
	out.Requests = make(map[string]RequestRecord, len(s.Requests))
	for key, value := range s.Requests {
		value.Result = value.Result.Clone()
		out.Requests[key] = value
	}
	out.LegacyImports = cloneLegacyImportJobs(s.LegacyImports)
	return out
}
