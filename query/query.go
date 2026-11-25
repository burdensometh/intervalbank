package query

import (
	"fmt"
	"sort"

	"intervalbank/audit"
	"intervalbank/index"
	"intervalbank/temporal"
)

type Snapshot struct {
	Rows     []temporal.Row
	Index    *index.Index
	Ledger   *audit.Ledger
	Sequence uint64
}

type Result struct {
	Found      bool          `json:"found"`
	Deleted    bool          `json:"deleted,omitempty"`
	Row        *temporal.Row `json:"row,omitempty"`
	Sequence   uint64        `json:"sequence"`
	AuditRoot  string        `json:"audit_root"`
	Candidates int           `json:"candidates"`
}

type Segment struct {
	Valid temporal.Interval `json:"valid"`
	Row   temporal.Row      `json:"row"`
}

type Difference struct {
	Key         string         `json:"key"`
	ValidAt     int64          `json:"valid_at"`
	LeftAt      int64          `json:"left_recorded_at"`
	RightAt     int64          `json:"right_recorded_at"`
	Left        Result         `json:"left"`
	Right       Result         `json:"right"`
	Changed     bool           `json:"changed"`
	LeftRoot    string         `json:"left_root"`
	RightRoot   string         `json:"right_root"`
	Explanation []audit.Change `json:"explanation,omitempty"`
}

func Point(snapshot Snapshot, key string, validAt, recordedAt int64) (Result, error) {
	if snapshot.Index == nil || snapshot.Ledger == nil {
		return Result{}, fmt.Errorf("query snapshot is incomplete")
	}
	candidates := snapshot.Index.PointCandidates(key, validAt, recordedAt)
	result := Result{Sequence: snapshot.Sequence, AuditRoot: snapshot.Ledger.RootAtRecorded(recordedAt), Candidates: len(candidates)}
	for _, rowIndex := range candidates {
		if rowIndex < 0 || rowIndex >= len(snapshot.Rows) {
			return Result{}, fmt.Errorf("index returned row %d outside snapshot", rowIndex)
		}
		row := snapshot.Rows[rowIndex]
		if !row.Visible(validAt, recordedAt) {
			continue
		}
		if result.Row != nil {
			return Result{}, fmt.Errorf("multiple visible rows %s and %s for key %q", result.Row.ID, row.ID, key)
		}
		copy := row.Clone()
		result.Row = &copy
		result.Found = !row.Tombstone
		result.Deleted = row.Tombstone
	}
	return result, nil
}

func PointReference(rows []temporal.Row, ledger *audit.Ledger, sequence uint64, key string, validAt, recordedAt int64) (Result, error) {
	result := Result{Sequence: sequence, AuditRoot: ledger.RootAtRecorded(recordedAt), Candidates: len(rows)}
	for _, row := range rows {
		if row.Key != key || !row.Visible(validAt, recordedAt) {
			continue
		}
		if result.Row != nil {
			return Result{}, fmt.Errorf("multiple visible rows %s and %s for key %q", result.Row.ID, row.ID, key)
		}
		copy := row.Clone()
		result.Row = &copy
		result.Found = !row.Tombstone
		result.Deleted = row.Tombstone
	}
	return result, nil
}

func Range(snapshot Snapshot, key string, valid temporal.Interval, recordedAt int64) ([]Segment, error) {
	indexes := snapshot.Index.RangeCandidates(key, valid, recordedAt)
	segments := make([]Segment, 0, len(indexes))
	for _, rowIndex := range indexes {
		if rowIndex < 0 || rowIndex >= len(snapshot.Rows) {
			return nil, fmt.Errorf("index returned row %d outside snapshot", rowIndex)
		}
		row := snapshot.Rows[rowIndex]
		intersection, ok := row.Valid.Intersection(valid)
		if !ok || !row.Recorded.Contains(recordedAt) || row.Tombstone {
			continue
		}
		segments = append(segments, Segment{Valid: intersection, Row: row.Clone()})
	}
	sort.Slice(segments, func(i, j int) bool {
		if segments[i].Valid.From != segments[j].Valid.From {
			return segments[i].Valid.From < segments[j].Valid.From
		}
		return segments[i].Row.ID < segments[j].Row.ID
	})
	for idx := 1; idx < len(segments); idx++ {
		if segments[idx-1].Valid.Overlaps(segments[idx].Valid) {
			return nil, fmt.Errorf("range result overlaps at rows %s and %s", segments[idx-1].Row.ID, segments[idx].Row.ID)
		}
	}
	return segments, nil
}

func Compare(snapshot Snapshot, key string, validAt, leftRecordedAt, rightRecordedAt int64) (Difference, error) {
	left, err := Point(snapshot, key, validAt, leftRecordedAt)
	if err != nil {
		return Difference{}, err
	}
	right, err := Point(snapshot, key, validAt, rightRecordedAt)
	if err != nil {
		return Difference{}, err
	}
	diff := Difference{
		Key: key, ValidAt: validAt, LeftAt: leftRecordedAt, RightAt: rightRecordedAt,
		Left: left, Right: right, LeftRoot: left.AuditRoot, RightRoot: right.AuditRoot,
		Changed: !sameResult(left, right),
	}
	if diff.Changed {
		for _, receipt := range snapshot.Ledger.Receipts {
			if receipt.RecordedAt <= leftRecordedAt || receipt.RecordedAt > rightRecordedAt {
				continue
			}
			for _, change := range receipt.Changes {
				if change.Key == key && (temporal.Interval{From: change.ValidFrom, To: change.ValidTo}).Contains(validAt) {
					diff.Explanation = append(diff.Explanation, change)
				}
			}
		}
	}
	return diff, nil
}

func sameResult(left, right Result) bool {
	if left.Found != right.Found || left.Deleted != right.Deleted {
		return false
	}
	if left.Row == nil || right.Row == nil {
		return left.Row == nil && right.Row == nil
	}
	return left.Row.Tombstone == right.Row.Tombstone && left.Row.Value.Equal(right.Row.Value)
}

type EquivalenceReport struct {
	Healthy  bool     `json:"healthy"`
	Checked  int      `json:"checked"`
	Problems []string `json:"problems,omitempty"`
}

func VerifyPoints(snapshot Snapshot) EquivalenceReport {
	report := EquivalenceReport{Healthy: true}
	validPoints := boundaryPoints(snapshot.Rows, true)
	recordedPoints := boundaryPoints(snapshot.Rows, false)
	keys := snapshot.Index.Keys()
	for _, key := range keys {
		for _, validAt := range validPoints {
			for _, recordedAt := range recordedPoints {
				indexed, indexedErr := Point(snapshot, key, validAt, recordedAt)
				reference, referenceErr := PointReference(snapshot.Rows, snapshot.Ledger, snapshot.Sequence, key, validAt, recordedAt)
				report.Checked++
				if (indexedErr == nil) != (referenceErr == nil) || indexedErr == nil && !sameResult(indexed, reference) {
					report.Problems = append(report.Problems, fmt.Sprintf("key=%q valid=%d recorded=%d indexed=%v reference=%v", key, validAt, recordedAt, indexedErr, referenceErr))
				}
			}
		}
	}
	report.Healthy = len(report.Problems) == 0
	return report
}

func boundaryPoints(rows []temporal.Row, valid bool) []int64 {
	seen := make(map[int64]struct{})
	for _, row := range rows {
		interval := row.Recorded
		if valid {
			interval = row.Valid
		}
		seen[interval.From] = struct{}{}
		if interval.From > -1<<63 {
			seen[interval.From-1] = struct{}{}
		}
		if !interval.To.Infinite {
			seen[interval.To.Value] = struct{}{}
			if interval.To.Value > -1<<63 {
				seen[interval.To.Value-1] = struct{}{}
			}
		}
	}
	points := make([]int64, 0, len(seen))
	for point := range seen {
		points = append(points, point)
	}
	sort.Slice(points, func(i, j int) bool { return points[i] < points[j] })
	return points
}
