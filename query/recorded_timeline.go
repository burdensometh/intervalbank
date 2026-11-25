package query

import (
	"fmt"
	"sort"

	"intervalbank/temporal"
)

type RecordedSegment struct {
	Recorded temporal.Interval `json:"recorded"`
	Found    bool              `json:"found"`
	Deleted  bool              `json:"deleted,omitempty"`
	Value    temporal.Value    `json:"value,omitempty"`
	RowID    string            `json:"row_id,omitempty"`
	Root     string            `json:"root"`
}

// RecordedTimeline answers how knowledge about one valid instant changed over
// database time. Unlike History, it excludes versions for other valid ranges.
func RecordedTimeline(snapshot Snapshot, key string, validAt int64) ([]RecordedSegment, error) {
	var intervals []temporal.Interval
	for _, row := range snapshot.Rows {
		if row.Key == key && row.Valid.Contains(validAt) {
			intervals = append(intervals, row.Recorded)
		}
	}
	partition, err := temporal.Partition(intervals)
	if err != nil {
		return nil, err
	}
	var out []RecordedSegment
	for _, piece := range partition {
		result, err := Point(snapshot, key, validAt, piece.From)
		if err != nil {
			return nil, err
		}
		segment := RecordedSegment{Recorded: piece, Found: result.Found, Deleted: result.Deleted, Root: result.AuditRoot}
		if result.Row != nil {
			segment.Value = result.Row.Value
			segment.RowID = result.Row.ID
		}
		out = append(out, segment)
	}
	return coalesceRecorded(out), nil
}

func coalesceRecorded(segments []RecordedSegment) []RecordedSegment {
	var out []RecordedSegment
	for _, segment := range segments {
		if len(out) == 0 {
			out = append(out, segment)
			continue
		}
		last := &out[len(out)-1]
		if last.Found == segment.Found && last.Deleted == segment.Deleted && last.Value.Equal(segment.Value) && last.Root == segment.Root &&
			!last.Recorded.To.Infinite && last.Recorded.To.Value == segment.Recorded.From {
			last.Recorded.To = segment.Recorded.To
			continue
		}
		out = append(out, segment)
	}
	return out
}

type KnowledgeTransition struct {
	RecordedAt int64            `json:"recorded_at"`
	Before     *RecordedSegment `json:"before,omitempty"`
	After      RecordedSegment  `json:"after"`
	ReceiptSeq uint64           `json:"receipt_sequence"`
	RequestID  string           `json:"request_id"`
	Reasons    []string         `json:"reasons,omitempty"`
}

func KnowledgeTransitions(snapshot Snapshot, key string, validAt int64) ([]KnowledgeTransition, error) {
	timeline, err := RecordedTimeline(snapshot, key, validAt)
	if err != nil {
		return nil, err
	}
	receiptsByTime := make(map[int64][]int)
	for idx, receipt := range snapshot.Ledger.Receipts {
		receiptsByTime[receipt.RecordedAt] = append(receiptsByTime[receipt.RecordedAt], idx)
	}
	var transitions []KnowledgeTransition
	for idx, segment := range timeline {
		transition := KnowledgeTransition{RecordedAt: segment.Recorded.From, After: segment}
		if idx > 0 {
			copy := timeline[idx-1]
			transition.Before = &copy
		}
		for _, receiptIndex := range receiptsByTime[segment.Recorded.From] {
			receipt := snapshot.Ledger.Receipts[receiptIndex]
			for _, change := range receipt.Changes {
				interval := temporal.Interval{From: change.ValidFrom, To: change.ValidTo}
				if change.Key == key && interval.Contains(validAt) {
					transition.ReceiptSeq = receipt.Sequence
					transition.RequestID = receipt.RequestID
					if change.Reason != "" {
						transition.Reasons = append(transition.Reasons, change.Reason)
					}
				}
			}
		}
		sort.Strings(transition.Reasons)
		if transition.ReceiptSeq == 0 {
			return nil, fmt.Errorf("recorded segment at %d has no explaining receipt", segment.Recorded.From)
		}
		transitions = append(transitions, transition)
	}
	return transitions, nil
}
