package write

import (
	"encoding/json"
	"fmt"
	"sort"

	"intervalbank/temporal"
)

type Correction struct {
	Key        string            `json:"key"`
	Valid      temporal.Interval `json:"valid"`
	Value      temporal.Value    `json:"value"`
	Tombstone  bool              `json:"tombstone,omitempty"`
	Reason     string            `json:"reason,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

func NewCorrection(key string, from int64, to temporal.Bound, raw json.RawMessage, reason string) (Correction, error) {
	if key == "" {
		return Correction{}, fmt.Errorf("correction key is required")
	}
	canonicalKey, err := temporal.CanonicalKey(key)
	if err != nil {
		return Correction{}, fmt.Errorf("correction key: %w", err)
	}
	valid, err := temporal.NewInterval(from, to)
	if err != nil {
		return Correction{}, err
	}
	value, err := temporal.NewValue(raw)
	if err != nil {
		return Correction{}, err
	}
	return Correction{Key: canonicalKey, Valid: valid, Value: value, Reason: reason}, nil
}

func (c Correction) Validate() error {
	if c.Key == "" {
		return fmt.Errorf("correction key is required")
	}
	if err := c.Valid.Validate(); err != nil {
		return err
	}
	if len(c.Value.Raw) == 0 {
		return fmt.Errorf("correction value is required; use JSON null explicitly")
	}
	return nil
}

type Plan struct {
	Key            string              `json:"key"`
	RecordedAt     int64               `json:"recorded_at"`
	Snapshot       uint64              `json:"snapshot"`
	Correction     Correction          `json:"correction"`
	Closed         []temporal.Row      `json:"closed"`
	Created        []temporal.Row      `json:"created"`
	SourceIDs      []string            `json:"source_ids"`
	Covered        []temporal.Interval `json:"covered"`
	Uncovered      []temporal.Interval `json:"uncovered"`
	ExpectedChange bool                `json:"expected_change"`
}

// PlanCorrection derives a complete replacement from immutable snapshot rows.
// The caller provides the final transaction identity so row IDs are stable
// across journal serialization and recovery.
func PlanCorrection(rows []temporal.Row, correction Correction, recordedAt int64, sequence uint64, transaction, requestID string) (Plan, error) {
	if err := correction.Validate(); err != nil {
		return Plan{}, err
	}
	// Literal Correction values bypass NewCorrection (legacy replay, branch
	// reconciliation); canonicalize here so every planned row and lookup uses
	// the same binary-safe key identity. CanonicalKey is idempotent.
	canonicalKey, err := temporal.CanonicalKey(correction.Key)
	if err != nil {
		return Plan{}, fmt.Errorf("correction key: %w", err)
	}
	correction.Key = canonicalKey
	if transaction == "" || requestID == "" {
		return Plan{}, fmt.Errorf("transaction and request identity are required")
	}
	plan := Plan{Key: correction.Key, RecordedAt: recordedAt, Snapshot: sequence - 1, Correction: correction}
	current := currentForKey(rows, correction.Key)
	if err := validateCurrentNonOverlap(current); err != nil {
		return Plan{}, err
	}

	ordinal := 0
	remaining := []temporal.Interval{correction.Valid}
	for _, source := range current {
		intersection, overlaps := source.Valid.Intersection(correction.Valid)
		if !overlaps {
			continue
		}
		if recordedAt <= source.Recorded.From {
			return Plan{}, fmt.Errorf("record time %d does not follow source row %s at %d", recordedAt, source.ID, source.Recorded.From)
		}
		closed := source.Clone()
		closed.Recorded.To = temporal.Finite(recordedAt)
		plan.Closed = append(plan.Closed, closed)
		plan.SourceIDs = append(plan.SourceIDs, source.ID)
		plan.Covered = append(plan.Covered, intersection)
		remaining = subtractMany(remaining, intersection)

		for _, fragment := range source.Valid.Subtract(correction.Valid) {
			created := carryForward(source, fragment, recordedAt, sequence, transaction, requestID, ordinal)
			ordinal++
			plan.Created = append(plan.Created, created)
		}
	}

	// The correction row covers the requested interval even where no prior fact
	// existed. Source parents explain only the portions it replaces.
	target := temporal.Row{
		ID:          temporal.StableRowID(correction.Key, correction.Valid, recordedAt, sequence, ordinal),
		Key:         correction.Key,
		Valid:       correction.Valid,
		Recorded:    temporal.MustInterval(recordedAt, temporal.Infinity()),
		Value:       correction.Value,
		Tombstone:   correction.Tombstone,
		Sequence:    sequence,
		Transaction: transaction,
		RequestID:   requestID,
		Reason:      correction.Reason,
		Parents:     append([]string(nil), plan.SourceIDs...),
		Attributes:  cloneMap(correction.Attributes),
	}
	plan.Created = append(plan.Created, target)
	plan.Uncovered = remaining
	plan.Created = coalesceCreated(plan.Created, recordedAt, sequence, transaction, requestID)
	plan.ExpectedChange = !sameCurrentProjection(current, applyPlanCurrent(current, plan))
	return plan, nil
}

func currentForKey(rows []temporal.Row, key string) []temporal.Row {
	var out []temporal.Row
	for _, row := range rows {
		if row.Key == key && row.Current() {
			out = append(out, row.Clone())
		}
	}
	temporal.SortRows(out)
	return out
}

func validateCurrentNonOverlap(rows []temporal.Row) error {
	for idx, row := range rows {
		if err := row.Validate(); err != nil {
			return err
		}
		if idx > 0 && rows[idx-1].Valid.Overlaps(row.Valid) {
			return fmt.Errorf("current rows %s and %s overlap for key %q", rows[idx-1].ID, row.ID, row.Key)
		}
	}
	return nil
}

func carryForward(source temporal.Row, valid temporal.Interval, recordedAt int64, sequence uint64, transaction, requestID string, ordinal int) temporal.Row {
	return temporal.Row{
		ID:          temporal.StableRowID(source.Key, valid, recordedAt, sequence, ordinal),
		Key:         source.Key,
		Valid:       valid,
		Recorded:    temporal.MustInterval(recordedAt, temporal.Infinity()),
		Value:       source.Value,
		Tombstone:   source.Tombstone,
		Sequence:    sequence,
		Transaction: transaction,
		RequestID:   requestID,
		Reason:      "carry-forward: " + source.Reason,
		Parents:     []string{source.ID},
		Attributes:  cloneMap(source.Attributes),
	}
}

func subtractMany(intervals []temporal.Interval, cut temporal.Interval) []temporal.Interval {
	var out []temporal.Interval
	for _, interval := range intervals {
		out = append(out, interval.Subtract(cut)...)
	}
	return out
}

func applyPlanCurrent(current []temporal.Row, plan Plan) []temporal.Row {
	closed := make(map[string]struct{}, len(plan.Closed))
	for _, row := range plan.Closed {
		closed[row.ID] = struct{}{}
	}
	var out []temporal.Row
	for _, row := range current {
		if _, ok := closed[row.ID]; !ok {
			out = append(out, row)
		}
	}
	out = append(out, plan.Created...)
	temporal.SortRows(out)
	return out
}

func sameCurrentProjection(left, right []temporal.Row) bool {
	if len(left) != len(right) {
		return false
	}
	for idx := range left {
		a, b := left[idx], right[idx]
		if a.Key != b.Key || a.Valid != b.Valid || a.Tombstone != b.Tombstone || !a.Value.Equal(b.Value) {
			return false
		}
	}
	return true
}

func coalesceCreated(rows []temporal.Row, recordedAt int64, sequence uint64, transaction, requestID string) []temporal.Row {
	if len(rows) < 2 {
		return rows
	}
	temporal.SortRows(rows)
	out := make([]temporal.Row, 0, len(rows))
	for _, row := range rows {
		if len(out) == 0 {
			out = append(out, row)
			continue
		}
		last := &out[len(out)-1]
		if mergeable(*last, row) && !last.Valid.To.Infinite && last.Valid.To.Value == row.Valid.From {
			last.Valid.To = row.Valid.To
			last.Parents = unionStrings(last.Parents, row.Parents)
			last.ID = temporal.StableRowID(last.Key, last.Valid, recordedAt, sequence, len(out)-1)
			continue
		}
		out = append(out, row)
	}
	return out
}

func mergeable(left, right temporal.Row) bool {
	return left.Key == right.Key && left.Recorded == right.Recorded && left.Tombstone == right.Tombstone &&
		left.Value.Equal(right.Value) && mapsEqual(left.Attributes, right.Attributes)
}

func mapsEqual(left, right map[string]string) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if right[key] != value {
			return false
		}
	}
	return true
}

func unionStrings(left, right []string) []string {
	seen := make(map[string]struct{}, len(left)+len(right))
	for _, value := range append(append([]string(nil), left...), right...) {
		seen[value] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for value := range seen {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func cloneMap(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}
