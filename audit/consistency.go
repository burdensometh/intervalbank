package audit

import (
	"fmt"
	"sort"

	"intervalbank/temporal"
)

type ConsistencyFinding struct {
	Code        string `json:"code"`
	Sequence    uint64 `json:"sequence,omitempty"`
	RowID       string `json:"row_id,omitempty"`
	RequestID   string `json:"request_id,omitempty"`
	Description string `json:"description"`
}

type ConsistencyReport struct {
	Healthy  bool                 `json:"healthy"`
	Rows     int                  `json:"rows"`
	Receipts int                  `json:"receipts"`
	Findings []ConsistencyFinding `json:"findings,omitempty"`
}

// CheckConsistency ties every row version to its introducing receipt and every
// closed ID to the receipt whose record time ends it. This is stricter than
// validating the hash chain or row intervals separately.
func CheckConsistency(rows []temporal.Row, ledger *Ledger) ConsistencyReport {
	report := ConsistencyReport{Healthy: true, Rows: len(rows), Receipts: len(ledger.Receipts)}
	byID := make(map[string]temporal.Row, len(rows))
	createdAt := make(map[string]uint64, len(rows))
	closedAt := make(map[string]uint64)
	receiptBySequence := make(map[uint64]Receipt, len(ledger.Receipts))
	for _, row := range rows {
		if _, exists := byID[row.ID]; exists {
			report.add("duplicate-row", row.Sequence, row.ID, row.RequestID, "row identity appears more than once")
		}
		byID[row.ID] = row
	}
	for _, receipt := range ledger.Receipts {
		receiptBySequence[receipt.Sequence] = receipt
		seenCreated := make(map[string]struct{})
		seenClosed := make(map[string]struct{})
		for _, change := range receipt.Changes {
			for _, id := range change.Created {
				if _, duplicate := seenCreated[id]; duplicate {
					report.add("duplicate-created-in-receipt", receipt.Sequence, id, receipt.RequestID, "receipt lists a created row twice")
				}
				seenCreated[id] = struct{}{}
				if prior, exists := createdAt[id]; exists {
					report.add("created-by-two-receipts", receipt.Sequence, id, receipt.RequestID, fmt.Sprintf("row was already introduced at sequence %d", prior))
				}
				createdAt[id] = receipt.Sequence
				row, exists := byID[id]
				if !exists {
					report.add("created-row-missing", receipt.Sequence, id, receipt.RequestID, "receipt introduces a row absent from the snapshot")
					continue
				}
				if row.Sequence != receipt.Sequence || row.Transaction != receipt.Transaction || row.RequestID != receipt.RequestID {
					report.add("created-row-identity", receipt.Sequence, id, receipt.RequestID, "row sequence, transaction, or request differs from its receipt")
				}
				if receipt.Kind == ReceiptKindLegacyBackfill {
					// A backfill deliberately preserves each legacy row's
					// original recorded-from; the receipt time is the
					// monotonic migration commit clock instead. The v1 shape
					// only ever had an open recorded end.
					if !row.Recorded.To.Infinite {
						report.add("backfill-row-record-interval", receipt.Sequence, id, receipt.RequestID, "backfilled legacy row must keep an open recorded interval")
					}
				} else if row.Recorded.From != receipt.RecordedAt && row.Sequence != 1 {
					report.add("created-row-record-time", receipt.Sequence, id, receipt.RequestID, "row recorded-from differs from receipt time")
				}
				if row.Key != change.Key || !row.Valid.Overlaps(temporal.Interval{From: change.ValidFrom, To: change.ValidTo}) && len(row.Parents) == 0 {
					report.add("created-row-change-range", receipt.Sequence, id, receipt.RequestID, "row key or valid interval does not match the change")
				}
			}
			for _, id := range change.Closed {
				if _, duplicate := seenClosed[id]; duplicate {
					report.add("duplicate-closed-in-receipt", receipt.Sequence, id, receipt.RequestID, "receipt lists a closed row twice")
				}
				seenClosed[id] = struct{}{}
				if prior, exists := closedAt[id]; exists {
					report.add("closed-by-two-receipts", receipt.Sequence, id, receipt.RequestID, fmt.Sprintf("row was already closed at sequence %d", prior))
				}
				closedAt[id] = receipt.Sequence
				row, exists := byID[id]
				if !exists {
					report.add("closed-row-missing", receipt.Sequence, id, receipt.RequestID, "receipt closes a row absent from the snapshot")
					continue
				}
				if row.Recorded.To.Infinite || row.Recorded.To.Value != receipt.RecordedAt {
					report.add("closed-row-record-time", receipt.Sequence, id, receipt.RequestID, "closed row does not end at receipt time")
				}
				if row.Sequence >= receipt.Sequence {
					report.add("closed-row-order", receipt.Sequence, id, receipt.RequestID, "receipt closes a row from the same or a later sequence")
				}
			}
			if receipt.RowCount < len(seenCreated) {
				report.add("receipt-row-count", receipt.Sequence, "", receipt.RequestID, "receipt row count is smaller than rows created in that commit")
			}
		}
	}
	for _, row := range rows {
		if _, exists := createdAt[row.ID]; !exists {
			report.add("row-without-receipt", row.Sequence, row.ID, row.RequestID, "row is not introduced by any receipt")
		}
		if !row.Recorded.To.Infinite {
			if _, exists := closedAt[row.ID]; !exists {
				report.add("closed-row-without-change", row.Sequence, row.ID, row.RequestID, "historical row has no closing change")
			}
		}
		if _, exists := receiptBySequence[row.Sequence]; !exists {
			report.add("row-sequence-missing", row.Sequence, row.ID, row.RequestID, "row sequence has no receipt")
		}
	}
	report.Healthy = len(report.Findings) == 0
	sort.Slice(report.Findings, func(i, j int) bool {
		if report.Findings[i].Sequence != report.Findings[j].Sequence {
			return report.Findings[i].Sequence < report.Findings[j].Sequence
		}
		if report.Findings[i].Code != report.Findings[j].Code {
			return report.Findings[i].Code < report.Findings[j].Code
		}
		return report.Findings[i].RowID < report.Findings[j].RowID
	})
	return report
}

func (r *ConsistencyReport) add(code string, sequence uint64, rowID, requestID, description string) {
	r.Findings = append(r.Findings, ConsistencyFinding{Code: code, Sequence: sequence, RowID: rowID, RequestID: requestID, Description: description})
}
