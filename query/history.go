package query

import (
	"fmt"
	"sort"

	"intervalbank/audit"
	"intervalbank/temporal"
)

type HistoryEntry struct {
	Row          temporal.Row   `json:"row"`
	ReplacedBy   []string       `json:"replaced_by,omitempty"`
	ParentRows   []temporal.Row `json:"parent_rows,omitempty"`
	CommitRoot   string         `json:"commit_root"`
	RecordedOpen bool           `json:"recorded_open"`
}

// History builds an explanatory projection from rows and the receipt ledger.
// It intentionally uses index history candidates only for row discovery; all
// lineage and commit-root relationships are checked against authoritative
// rows and receipts.
func History(snapshot Snapshot, key string) ([]HistoryEntry, error) {
	indexes := snapshot.Index.HistoryCandidates(key)
	byID := make(map[string]temporal.Row)
	children := make(map[string][]string)
	for _, row := range snapshot.Rows {
		byID[row.ID] = row
		for _, parent := range row.Parents {
			children[parent] = append(children[parent], row.ID)
		}
	}
	rootBySequence := make(map[uint64]string)
	for _, receipt := range snapshot.Ledger.Receipts {
		rootBySequence[receipt.Sequence] = receipt.Root
	}
	entries := make([]HistoryEntry, 0, len(indexes))
	for _, rowIndex := range indexes {
		if rowIndex < 0 || rowIndex >= len(snapshot.Rows) {
			return nil, fmt.Errorf("history index %d outside snapshot", rowIndex)
		}
		row := snapshot.Rows[rowIndex]
		entry := HistoryEntry{Row: row.Clone(), RecordedOpen: row.Current(), CommitRoot: rootBySequence[row.Sequence]}
		entry.ReplacedBy = append([]string(nil), children[row.ID]...)
		sort.Strings(entry.ReplacedBy)
		for _, parentID := range row.Parents {
			parent, ok := byID[parentID]
			if !ok {
				return nil, fmt.Errorf("row %s references unknown parent %s", row.ID, parentID)
			}
			entry.ParentRows = append(entry.ParentRows, parent.Clone())
		}
		temporal.SortRows(entry.ParentRows)
		entries = append(entries, entry)
	}
	sort.SliceStable(entries, func(i, j int) bool {
		left, right := entries[i].Row, entries[j].Row
		if left.Recorded.From != right.Recorded.From {
			return left.Recorded.From < right.Recorded.From
		}
		if left.Valid.From != right.Valid.From {
			return left.Valid.From < right.Valid.From
		}
		return left.ID < right.ID
	})
	return entries, nil
}

type TimelineSegment struct {
	Valid     temporal.Interval `json:"valid"`
	Found     bool              `json:"found"`
	Deleted   bool              `json:"deleted,omitempty"`
	Value     temporal.Value    `json:"value,omitempty"`
	RowID     string            `json:"row_id,omitempty"`
	AuditRoot string            `json:"audit_root"`
}

// Timeline returns a complete piecewise projection for a key at one recorded
// instant, including tombstone segments. It derives atomic boundaries from all
// rows visible at that recorded instant and confirms each segment by Point.
func Timeline(snapshot Snapshot, key string, recordedAt int64) ([]TimelineSegment, error) {
	var intervals []temporal.Interval
	for _, row := range snapshot.Rows {
		if row.Key == key && row.Recorded.Contains(recordedAt) {
			intervals = append(intervals, row.Valid)
		}
	}
	partition, err := temporal.Partition(intervals)
	if err != nil {
		return nil, err
	}
	segments := make([]TimelineSegment, 0, len(partition))
	for _, interval := range partition {
		result, err := Point(snapshot, key, interval.From, recordedAt)
		if err != nil {
			return nil, err
		}
		segment := TimelineSegment{Valid: interval, Found: result.Found, Deleted: result.Deleted, AuditRoot: result.AuditRoot}
		if result.Row != nil {
			segment.Value = result.Row.Value
			segment.RowID = result.Row.ID
		}
		segments = append(segments, segment)
	}
	return coalesceTimeline(segments), nil
}

func coalesceTimeline(segments []TimelineSegment) []TimelineSegment {
	var out []TimelineSegment
	for _, segment := range segments {
		if len(out) == 0 {
			out = append(out, segment)
			continue
		}
		last := &out[len(out)-1]
		if last.Found == segment.Found && last.Deleted == segment.Deleted && last.Value.Equal(segment.Value) &&
			last.AuditRoot == segment.AuditRoot && !last.Valid.To.Infinite && last.Valid.To.Value == segment.Valid.From {
			last.Valid.To = segment.Valid.To
			continue
		}
		out = append(out, segment)
	}
	return out
}

type RangeDifference struct {
	Valid   temporal.Interval `json:"valid"`
	Left    TimelineSegment   `json:"left"`
	Right   TimelineSegment   `json:"right"`
	Changed bool              `json:"changed"`
	Changes []audit.Change    `json:"changes,omitempty"`
}

// CompareRange compares two complete piecewise views over a requested range.
// It does not assume that their segmentation is identical.
func CompareRange(snapshot Snapshot, key string, valid temporal.Interval, leftAt, rightAt int64) ([]RangeDifference, error) {
	left, err := Timeline(snapshot, key, leftAt)
	if err != nil {
		return nil, err
	}
	right, err := Timeline(snapshot, key, rightAt)
	if err != nil {
		return nil, err
	}
	intervals := []temporal.Interval{valid}
	for _, segment := range append(append([]TimelineSegment(nil), left...), right...) {
		if intersection, ok := segment.Valid.Intersection(valid); ok {
			intervals = append(intervals, intersection)
		}
	}
	partition, err := temporal.Partition(intervals)
	if err != nil {
		return nil, err
	}
	var out []RangeDifference
	for _, piece := range partition {
		intersection, ok := piece.Intersection(valid)
		if !ok {
			continue
		}
		leftSegment := segmentAt(left, intersection.From, snapshot.Ledger.RootAtRecorded(leftAt))
		rightSegment := segmentAt(right, intersection.From, snapshot.Ledger.RootAtRecorded(rightAt))
		diff := RangeDifference{Valid: intersection, Left: leftSegment, Right: rightSegment}
		diff.Changed = leftSegment.Found != rightSegment.Found || leftSegment.Deleted != rightSegment.Deleted || !leftSegment.Value.Equal(rightSegment.Value)
		if diff.Changed {
			for _, receipt := range snapshot.Ledger.Receipts {
				if receipt.RecordedAt <= leftAt || receipt.RecordedAt > rightAt {
					continue
				}
				for _, change := range receipt.Changes {
					changeInterval := temporal.Interval{From: change.ValidFrom, To: change.ValidTo}
					if change.Key == key && changeInterval.Overlaps(intersection) {
						diff.Changes = append(diff.Changes, change)
					}
				}
			}
		}
		out = append(out, diff)
	}
	return coalesceRangeDiff(out), nil
}

func segmentAt(segments []TimelineSegment, point int64, root string) TimelineSegment {
	for _, segment := range segments {
		if segment.Valid.Contains(point) {
			return segment
		}
	}
	return TimelineSegment{Valid: temporal.MustInterval(point, temporal.Finite(point+1)), AuditRoot: root}
}

func coalesceRangeDiff(values []RangeDifference) []RangeDifference {
	var out []RangeDifference
	for _, value := range values {
		if len(out) == 0 {
			out = append(out, value)
			continue
		}
		last := &out[len(out)-1]
		if last.Changed == value.Changed && sameTimelineValue(last.Left, value.Left) && sameTimelineValue(last.Right, value.Right) &&
			!last.Valid.To.Infinite && last.Valid.To.Value == value.Valid.From {
			last.Valid.To = value.Valid.To
			last.Changes = unionChanges(last.Changes, value.Changes)
			continue
		}
		out = append(out, value)
	}
	return out
}

func sameTimelineValue(left, right TimelineSegment) bool {
	return left.Found == right.Found && left.Deleted == right.Deleted && left.Value.Equal(right.Value) && left.AuditRoot == right.AuditRoot
}

func unionChanges(left, right []audit.Change) []audit.Change {
	seen := make(map[string]audit.Change)
	for _, change := range append(append([]audit.Change(nil), left...), right...) {
		key := fmt.Sprintf("%s/%d/%s", change.Key, change.ValidFrom, change.ValidTo.String())
		seen[key] = change
	}
	out := make([]audit.Change, 0, len(seen))
	for _, change := range seen {
		out = append(out, change)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if comparison := temporal.CompareEncodedKeys(out[i].Key, out[j].Key); comparison != 0 {
			return comparison < 0
		}
		if out[i].ValidFrom != out[j].ValidFrom {
			return out[i].ValidFrom < out[j].ValidFrom
		}
		return out[i].ValidTo.Compare(out[j].ValidTo) < 0
	})
	return out
}
