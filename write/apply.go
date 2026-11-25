package write

import (
	"fmt"

	"intervalbank/temporal"
)

// Apply applies a planned correction to a row slice. It replaces the source
// row versions with their closed copies and appends all new current fragments.
func Apply(rows []temporal.Row, plan Plan) ([]temporal.Row, error) {
	closed := make(map[string]temporal.Row, len(plan.Closed))
	for _, row := range plan.Closed {
		closed[row.ID] = row
	}
	found := make(map[string]bool, len(closed))
	out := make([]temporal.Row, 0, len(rows)+len(plan.Created))
	for _, row := range rows {
		if replacement, ok := closed[row.ID]; ok {
			if !row.Current() {
				return nil, fmt.Errorf("plan tries to close non-current row %s", row.ID)
			}
			out = append(out, replacement.Clone())
			found[row.ID] = true
		} else {
			out = append(out, row.Clone())
		}
	}
	for id := range closed {
		if !found[id] {
			return nil, fmt.Errorf("planned source row %s is absent", id)
		}
	}
	for _, row := range plan.Created {
		if err := row.Validate(); err != nil {
			return nil, err
		}
		out = append(out, row.Clone())
	}
	temporal.SortRows(out)
	if err := ValidateRows(out); err != nil {
		return nil, err
	}
	return out, nil
}

func ApplyMany(rows []temporal.Row, plans []Plan) ([]temporal.Row, error) {
	working := temporal.CloneRows(rows)
	var err error
	for _, plan := range plans {
		working, err = Apply(working, plan)
		if err != nil {
			return nil, fmt.Errorf("apply plan for %q: %w", plan.Key, err)
		}
	}
	return working, nil
}

// ValidateRows proves the bitemporal uniqueness invariant by checking every
// pair whose valid and recorded intervals overlap. It is quadratic by design
// and is used at commit boundaries and by the independent verifier.
func ValidateRows(rows []temporal.Row) error {
	ids := make(map[string]struct{}, len(rows))
	for idx, row := range rows {
		if err := row.Validate(); err != nil {
			return err
		}
		if _, exists := ids[row.ID]; exists {
			return fmt.Errorf("duplicate row id %s", row.ID)
		}
		ids[row.ID] = struct{}{}
		for otherIdx := idx + 1; otherIdx < len(rows); otherIdx++ {
			other := rows[otherIdx]
			if row.Key != other.Key {
				continue
			}
			if row.Valid.Overlaps(other.Valid) && row.Recorded.Overlaps(other.Recorded) {
				return fmt.Errorf("rows %s and %s are simultaneously visible for key %q", row.ID, other.ID, row.Key)
			}
		}
	}
	return nil
}
