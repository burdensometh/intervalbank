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
	// ImportedReceipts is populated only by a legacy v1 import, which may
	// publish several receipts in one atomic frame (one per original v1
	// record time). A normal commit produces exactly one receipt represented
	// by the top-level fields.
	ImportedReceipts []audit.Receipt `json:"imported_receipts,omitempty"`
	Replayed         bool            `json:"replayed,omitempty"`
}

func (r Result) Clone() Result {
	out := r
	out.Changes = make([]audit.Change, len(r.Changes))
	for idx, change := range r.Changes {
		out.Changes[idx] = change
		out.Changes[idx].Closed = append([]string(nil), change.Closed...)
		out.Changes[idx].Created = append([]string(nil), change.Created...)
	}
	if r.ImportedReceipts != nil {
		out.ImportedReceipts = make([]audit.Receipt, len(r.ImportedReceipts))
		for idx, receipt := range r.ImportedReceipts {
			out.ImportedReceipts[idx] = cloneReceiptValue(receipt)
		}
	}
	return out
}

func cloneReceiptValue(receipt audit.Receipt) audit.Receipt {
	out := receipt
	if receipt.Changes != nil {
		out.Changes = make([]audit.Change, len(receipt.Changes))
		for idx, change := range receipt.Changes {
			out.Changes[idx] = change
			out.Changes[idx].Closed = append([]string(nil), change.Closed...)
			out.Changes[idx].Created = append([]string(nil), change.Created...)
		}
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
	return out
}
