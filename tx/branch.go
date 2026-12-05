package tx

import (
	"fmt"
	"sort"

	"intervalbank/audit"
	"intervalbank/temporal"
	"intervalbank/write"
)

type BranchSnapshot struct {
	Name      string         `json:"name"`
	Sequence  uint64         `json:"sequence"`
	AuditRoot string         `json:"audit_root"`
	Rows      []temporal.Row `json:"rows"`
}

func (db *Database) Branch(name string) (BranchSnapshot, error) {
	if name == "" {
		return BranchSnapshot{}, fmt.Errorf("branch name is required")
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	return BranchSnapshot{Name: name, Sequence: db.state.Sequence, AuditRoot: db.state.Ledger.Root(), Rows: temporal.CloneRows(db.state.Rows)}, nil
}

type BranchChange struct {
	Key        string              `json:"key"`
	Valid      []temporal.Interval `json:"valid"`
	BaseRows   []string            `json:"base_rows,omitempty"`
	BranchRows []string            `json:"branch_rows,omitempty"`
}

func DiffBranch(base, branch BranchSnapshot) ([]BranchChange, error) {
	if base.AuditRoot == "" || branch.AuditRoot == "" {
		return nil, fmt.Errorf("both branches need audit identity")
	}
	baseByKey := currentRowsByKey(base.Rows)
	branchByKey := currentRowsByKey(branch.Rows)
	keySet := make(map[string]struct{})
	for key := range baseByKey {
		keySet[key] = struct{}{}
	}
	for key := range branchByKey {
		keySet[key] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	temporal.SortCanonicalKeys(keys)
	var changes []BranchChange
	for _, key := range keys {
		baseRows := baseByKey[key]
		branchRows := branchByKey[key]
		if sameProjection(baseRows, branchRows) {
			continue
		}
		change := BranchChange{Key: key}
		for _, row := range baseRows {
			change.Valid = append(change.Valid, row.Valid)
			change.BaseRows = append(change.BaseRows, row.ID)
		}
		for _, row := range branchRows {
			change.Valid = append(change.Valid, row.Valid)
			change.BranchRows = append(change.BranchRows, row.ID)
		}
		change.Valid, _ = temporal.Normalize(change.Valid)
		sort.Strings(change.BaseRows)
		sort.Strings(change.BranchRows)
		changes = append(changes, change)
	}
	return changes, nil
}

type MergeConflict struct {
	Key       string            `json:"key"`
	Valid     temporal.Interval `json:"valid"`
	LeftName  string            `json:"left_name"`
	RightName string            `json:"right_name"`
	Reason    string            `json:"reason"`
}

// DetectBranchConflicts finds changed valid ranges shared by two descendants
// of the same base. It does not choose a winner or synthesize corrections.
func DetectBranchConflicts(base, left, right BranchSnapshot) ([]MergeConflict, error) {
	if left.Sequence < base.Sequence || right.Sequence < base.Sequence {
		return nil, fmt.Errorf("branch sequence predates base")
	}
	leftChanges, err := DiffBranch(base, left)
	if err != nil {
		return nil, err
	}
	rightChanges, err := DiffBranch(base, right)
	if err != nil {
		return nil, err
	}
	var conflicts []MergeConflict
	for _, l := range leftChanges {
		for _, r := range rightChanges {
			if l.Key != r.Key {
				continue
			}
			for _, li := range l.Valid {
				for _, ri := range r.Valid {
					if intersection, ok := li.Intersection(ri); ok {
						conflicts = append(conflicts, MergeConflict{Key: l.Key, Valid: intersection, LeftName: left.Name, RightName: right.Name, Reason: "both branches changed overlapping current projections"})
					}
				}
			}
		}
	}
	return conflicts, nil
}

func currentRowsByKey(rows []temporal.Row) map[string][]temporal.Row {
	out := make(map[string][]temporal.Row)
	for _, row := range rows {
		if row.Current() {
			out[row.Key] = append(out[row.Key], row.Clone())
		}
	}
	for key := range out {
		temporal.SortRows(out[key])
	}
	return out
}

func sameProjection(left, right []temporal.Row) bool {
	if len(left) != len(right) {
		return false
	}
	for idx := range left {
		if left[idx].Key != right[idx].Key || left[idx].Valid != right[idx].Valid || left[idx].Tombstone != right[idx].Tombstone || !left[idx].Value.Equal(right[idx].Value) {
			return false
		}
	}
	return true
}

// BranchDigest is stable across row order and excludes branch display name.
func BranchDigest(branch BranchSnapshot) (string, error) {
	rows := temporal.CloneRows(branch.Rows)
	temporal.SortRows(rows)
	return audit.RequestDigest(struct {
		Sequence  uint64         `json:"sequence"`
		AuditRoot string         `json:"audit_root"`
		Rows      []temporal.Row `json:"rows"`
	}{Sequence: branch.Sequence, AuditRoot: branch.AuditRoot, Rows: rows})
}

// CorrectionsForProjection is intentionally conservative: it can translate a
// branch projection only when every changed key has a single current segment.
// Complex branch reconciliation remains an explicit caller decision.
func CorrectionsForProjection(base, target BranchSnapshot, reason string) ([]write.Correction, error) {
	changes, err := DiffBranch(base, target)
	if err != nil {
		return nil, err
	}
	targetRows := currentRowsByKey(target.Rows)
	var corrections []write.Correction
	for _, change := range changes {
		rows := targetRows[change.Key]
		if len(rows) != 1 {
			return nil, fmt.Errorf("key %q has %d target segments; explicit reconciliation required", change.Key, len(rows))
		}
		row := rows[0]
		corrections = append(corrections, write.Correction{Key: row.Key, Valid: row.Valid, Value: row.Value, Tombstone: row.Tombstone, Reason: reason, Attributes: row.Attributes})
	}
	return corrections, nil
}
