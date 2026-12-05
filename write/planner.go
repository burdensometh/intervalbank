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
	valid, err := temporal.NewInterval(from, to)
	if err != nil {
		return Correction{}, err
	}
	value, err := temporal.NewValue(raw)
	if err != nil {
		return Correction{}, err
	}
	return Correction{Key: key, Valid: valid, Value: value, Reason: reason}, nil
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

// PlanCorrection is the exhaustive planner. It derives a complete replacement
// by scanning every row for the correction key. The caller provides the final
// transaction identity so row IDs are stable across journal serialization and
// recovery.
func PlanCorrection(rows []temporal.Row, correction Correction, recordedAt int64, sequence uint64, transaction, requestID string) (Plan, error) {
	if err := correction.Validate(); err != nil {
		return Plan{}, err
	}
	if transaction == "" || requestID == "" {
		return Plan{}, fmt.Errorf("transaction and request identity are required")
	}
	current := currentForKey(rows, correction.Key)
	return planCurrent(current, correction, recordedAt, sequence, transaction, requestID)
}

// PlanCorrectionFromCandidates derives the same plan as PlanCorrection when
// candidates is the complete set of current rows for correction.Key. Callers
// normally obtain candidates from a key index instead of scanning the full row
// set. Only current rows are accepted: historical rows, rows for another key,
// and duplicate identities are rejected before planning.
//
// The candidates are still only a snapshot. A caller that may race with
// another writer must bind them to an index generation and verify that
// generation before publishing the plan; this function deliberately does not
// infer freshness from the rows themselves.
func PlanCorrectionFromCandidates(candidates []temporal.Row, correction Correction, recordedAt int64, sequence uint64, transaction, requestID string) (Plan, error) {
	if err := correction.Validate(); err != nil {
		return Plan{}, err
	}
	if transaction == "" || requestID == "" {
		return Plan{}, fmt.Errorf("transaction and request identity are required")
	}
	current, err := normalizeCandidates(candidates, correction.Key)
	if err != nil {
		return Plan{}, err
	}
	return planCurrent(current, correction, recordedAt, sequence, transaction, requestID)
}

func normalizeCandidates(candidates []temporal.Row, key string) ([]temporal.Row, error) {
	seen := make(map[string]struct{}, len(candidates))
	current := make([]temporal.Row, len(candidates))
	for idx, row := range candidates {
		if err := row.Validate(); err != nil {
			return nil, fmt.Errorf("candidate row %s: %w", row.ID, err)
		}
		if row.Key != key {
			return nil, fmt.Errorf("candidate row %s belongs to key %q, want %q", row.ID, row.Key, key)
		}
		if !row.Current() {
			return nil, fmt.Errorf("candidate row %s is not a current version", row.ID)
		}
		if _, duplicate := seen[row.ID]; duplicate {
			return nil, fmt.Errorf("candidate row %s is repeated", row.ID)
		}
		seen[row.ID] = struct{}{}
		current[idx] = row.Clone()
	}
	temporal.SortRows(current)
	return current, nil
}

// planCurrent holds the shared planning algorithm. current is the complete,
// sorted set of current rows for correction.Key, so both the exhaustive and
// candidate-backed entry points produce byte-identical plans.
func planCurrent(current []temporal.Row, correction Correction, recordedAt int64, sequence uint64, transaction, requestID string) (Plan, error) {
	plan := Plan{Key: correction.Key, RecordedAt: recordedAt, Snapshot: sequence - 1, Correction: correction}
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
