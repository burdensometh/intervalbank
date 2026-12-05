package write

import (
	"fmt"

	"intervalbank/temporal"
)

// Precondition is an optional guard attached to one correction. At most one of
// its two expectations may be set; every guard in a group is judged against the
// same committed snapshot before any journal frame is written.
type Precondition struct {
	// ExpectedRowID requires the current row with this identity to cover part
	// of the correction's valid interval. It binds the rewrite to the exact
	// version observed by the client.
	ExpectedRowID string `json:"expected_row_id,omitempty"`
	// ExpectMissing requires the key to have no current row overlapping the
	// correction's valid interval, including tombstone fragments.
	ExpectMissing bool `json:"expect_missing,omitempty"`
}

// HasConditions reports whether the guard carries any expectation.
func (p Precondition) HasConditions() bool {
	return p.ExpectedRowID != "" || p.ExpectMissing
}

// Validate enforces the mutually-exclusive shape of the two expectations.
func (p Precondition) Validate() error {
	if p.ExpectedRowID != "" && p.ExpectMissing {
		return fmt.Errorf("precondition cannot require both row identity %q and absence", p.ExpectedRowID)
	}
	return nil
}

// ConflictError identifies the first guard that failed against the committed
// snapshot. A rejected group produces no journal frame and changes no rows.
type ConflictError struct {
	Key        string `json:"key"`
	Kind       string `json:"kind"`
	ExpectedID string `json:"expected_row_id,omitempty"`
	// ActualIDs are the current row identities behind the failure: the row
	// found where absence was required, or the overlaps seen when the expected
	// identity was absent or no longer covered the interval.
	ActualIDs []string `json:"actual_row_ids,omitempty"`
	Reason    string   `json:"reason"`
}

func (e *ConflictError) Error() string {
	switch e.Kind {
	case "row_identity":
		if len(e.ActualIDs) > 0 {
			return fmt.Sprintf("precondition conflict on key %q: expected current row %s, current overlaps are %v", e.Key, e.ExpectedID, e.ActualIDs)
		}
		return fmt.Sprintf("precondition conflict on key %q: expected current row %s which is absent or no longer current", e.Key, e.ExpectedID)
	case "missing":
		if len(e.ActualIDs) > 0 {
			return fmt.Sprintf("precondition conflict on key %q: expected no current rows, found %v", e.Key, e.ActualIDs)
		}
		return fmt.Sprintf("precondition conflict on key %q: expected no current rows", e.Key)
	default:
		return fmt.Sprintf("precondition conflict on key %q: %s", e.Key, e.Reason)
	}
}

// CheckPreconditions judges every guarded correction against one immutable
// committed view. The rows slice is the snapshot shared by the whole group, so
// no guard can observe a state another guard in the same request would not.
// The first failing correction (in request order) is returned; callers abort
// the entire group without journaling.
func CheckPreconditions(rows []temporal.Row, corrections []Correction) error {
	for _, correction := range corrections {
		precondition := correction.Precondition
		if !precondition.HasConditions() {
			continue
		}
		current := currentForKey(rows, correction.Key)
		if err := validateCurrentNonOverlap(current); err != nil {
			return err
		}
		overlaps := make([]string, 0, len(current))
		for _, row := range current {
			if _, ok := row.Valid.Intersection(correction.Valid); ok {
				overlaps = append(overlaps, row.ID)
			}
		}
		if precondition.ExpectMissing {
			if len(overlaps) > 0 {
				return &ConflictError{Key: correction.Key, Kind: "missing", ActualIDs: overlaps,
					Reason: "current rows overlap the correction's valid interval"}
			}
			continue
		}
		// Expected row identity: the row must still be current and cover part
		// of the interval this correction rewrites.
		matched := false
		for _, id := range overlaps {
			if id == precondition.ExpectedRowID {
				matched = true
				break
			}
		}
		if !matched {
			return &ConflictError{Key: correction.Key, Kind: "row_identity", ExpectedID: precondition.ExpectedRowID,
				ActualIDs: overlaps, Reason: "expected row is absent or no longer covers the correction's valid interval"}
		}
	}
	return nil
}
