package query

import (
	"fmt"
	"sort"

	"intervalbank/audit"
	"intervalbank/temporal"
)

// TimelineReference builds a piecewise view without using any index method or
// the production Timeline implementation. It exists as an independent oracle
// for fixtures and representative workloads.
func TimelineReference(rows []temporal.Row, ledger *audit.Ledger, key string, recordedAt int64) ([]TimelineSegment, error) {
	var visible []temporal.Row
	var intervals []temporal.Interval
	for _, row := range rows {
		if row.Key == key && row.Recorded.Contains(recordedAt) {
			visible = append(visible, row.Clone())
			intervals = append(intervals, row.Valid)
		}
	}
	partition, err := temporal.Partition(intervals)
	if err != nil {
		return nil, err
	}
	root := ledger.RootAtRecorded(recordedAt)
	var out []TimelineSegment
	for _, piece := range partition {
		var selected *temporal.Row
		for idx := range visible {
			if visible[idx].Valid.Contains(piece.From) {
				if selected != nil {
					return nil, fmt.Errorf("oracle found rows %s and %s at %s", selected.ID, visible[idx].ID, piece.String())
				}
				copy := visible[idx].Clone()
				selected = &copy
			}
		}
		if selected == nil {
			continue
		}
		out = append(out, TimelineSegment{
			Valid: piece, Found: !selected.Tombstone, Deleted: selected.Tombstone,
			Value: selected.Value, RowID: selected.ID, AuditRoot: root,
		})
	}
	return coalesceTimeline(out), nil
}

type MatrixPoint struct {
	Key        string `json:"key"`
	ValidAt    int64  `json:"valid_at"`
	RecordedAt int64  `json:"recorded_at"`
}

type MatrixMismatch struct {
	Point     MatrixPoint `json:"point"`
	Indexed   Result      `json:"indexed"`
	Reference Result      `json:"reference"`
	Error     string      `json:"error,omitempty"`
}

type MatrixReport struct {
	Checked    int              `json:"checked"`
	Equivalent bool             `json:"equivalent"`
	Mismatches []MatrixMismatch `json:"mismatches,omitempty"`
}

func CompareMatrix(snapshot Snapshot, points []MatrixPoint) MatrixReport {
	report := MatrixReport{Equivalent: true}
	for _, point := range points {
		indexed, indexedErr := Point(snapshot, point.Key, point.ValidAt, point.RecordedAt)
		reference, referenceErr := PointReference(snapshot.Rows, snapshot.Ledger, snapshot.Sequence, point.Key, point.ValidAt, point.RecordedAt)
		report.Checked++
		mismatch := MatrixMismatch{Point: point, Indexed: indexed, Reference: reference}
		if indexedErr != nil || referenceErr != nil {
			if fmt.Sprint(indexedErr) != fmt.Sprint(referenceErr) {
				mismatch.Error = fmt.Sprintf("indexed=%v reference=%v", indexedErr, referenceErr)
				report.Mismatches = append(report.Mismatches, mismatch)
			}
			continue
		}
		if !sameResult(indexed, reference) || indexed.AuditRoot != reference.AuditRoot {
			report.Mismatches = append(report.Mismatches, mismatch)
		}
	}
	report.Equivalent = len(report.Mismatches) == 0
	return report
}

// BoundaryMatrix derives a deterministic matrix from every row boundary plus
// caller-supplied interior points. The limit protects protocol users from an
// accidental cubic verification request.
func BoundaryMatrix(rows []temporal.Row, extraValid, extraRecorded []int64, limit int) ([]MatrixPoint, error) {
	if limit <= 0 {
		limit = 100000
	}
	keySet := make(map[string]struct{})
	var validIntervals, recordedIntervals []temporal.Interval
	for _, row := range rows {
		keySet[row.Key] = struct{}{}
		validIntervals = append(validIntervals, row.Valid)
		recordedIntervals = append(recordedIntervals, row.Recorded)
	}
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	temporal.SortCanonicalKeys(keys)
	validPoints := append(temporal.SamplePoints(validIntervals), extraValid...)
	recordedPoints := append(temporal.SamplePoints(recordedIntervals), extraRecorded...)
	validPoints = uniquePoints(validPoints)
	recordedPoints = uniquePoints(recordedPoints)
	if len(keys)*len(validPoints)*len(recordedPoints) > limit {
		return nil, fmt.Errorf("boundary matrix would contain %d points, limit is %d", len(keys)*len(validPoints)*len(recordedPoints), limit)
	}
	points := make([]MatrixPoint, 0, len(keys)*len(validPoints)*len(recordedPoints))
	for _, key := range keys {
		for _, validAt := range validPoints {
			for _, recordedAt := range recordedPoints {
				points = append(points, MatrixPoint{Key: key, ValidAt: validAt, RecordedAt: recordedAt})
			}
		}
	}
	return points, nil
}

func uniquePoints(points []int64) []int64 {
	seen := make(map[int64]struct{}, len(points))
	for _, point := range points {
		seen[point] = struct{}{}
	}
	out := make([]int64, 0, len(seen))
	for point := range seen {
		out = append(out, point)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
