package write

import (
	"fmt"
	"sort"

	"intervalbank/temporal"
)

type PlanEffect struct {
	Key              string              `json:"key"`
	Requested        temporal.Interval   `json:"requested"`
	ClosedRows       int                 `json:"closed_rows"`
	CreatedRows      int                 `json:"created_rows"`
	CarryRows        int                 `json:"carry_rows"`
	Covered          []temporal.Interval `json:"covered"`
	PreviouslyAbsent []temporal.Interval `json:"previously_absent"`
	SourceRows       []string            `json:"source_rows"`
	CreatedRowIDs    []string            `json:"created_row_ids"`
	ProjectionChange bool                `json:"projection_change"`
}

func ExplainPlan(plan Plan) PlanEffect {
	effect := PlanEffect{
		Key: plan.Key, Requested: plan.Correction.Valid, ClosedRows: len(plan.Closed),
		CreatedRows: len(plan.Created), Covered: append([]temporal.Interval(nil), plan.Covered...),
		PreviouslyAbsent: append([]temporal.Interval(nil), plan.Uncovered...),
		SourceRows:       append([]string(nil), plan.SourceIDs...), ProjectionChange: plan.ExpectedChange,
	}
	for _, row := range plan.Created {
		effect.CreatedRowIDs = append(effect.CreatedRowIDs, row.ID)
		if !row.Valid.Overlaps(plan.Correction.Valid) || row.Value.Equal(plan.Correction.Value) == false || row.Tombstone != plan.Correction.Tombstone {
			effect.CarryRows++
		}
	}
	sort.Strings(effect.SourceRows)
	sort.Strings(effect.CreatedRowIDs)
	return effect
}

type PlanValidation struct {
	Valid    bool     `json:"valid"`
	Problems []string `json:"problems,omitempty"`
}

func ValidatePlan(before []temporal.Row, plan Plan) PlanValidation {
	result := PlanValidation{Valid: true}
	if plan.Key == "" || plan.Key != plan.Correction.Key {
		result.Problems = append(result.Problems, "plan key differs from correction key")
	}
	if plan.RecordedAt <= 0 && len(before) > 0 {
		// Negative record times are legal, so this is only checked against rows
		// below; no standalone positivity rule is imposed.
	}
	beforeByID := make(map[string]temporal.Row, len(before))
	for _, row := range before {
		beforeByID[row.ID] = row
	}
	seenClosed := make(map[string]struct{})
	for _, row := range plan.Closed {
		original, ok := beforeByID[row.ID]
		if !ok {
			result.Problems = append(result.Problems, fmt.Sprintf("closed row %s is absent", row.ID))
			continue
		}
		if _, duplicate := seenClosed[row.ID]; duplicate {
			result.Problems = append(result.Problems, fmt.Sprintf("closed row %s is repeated", row.ID))
		}
		seenClosed[row.ID] = struct{}{}
		if !original.Current() || row.Recorded.To.Infinite || row.Recorded.To.Value != plan.RecordedAt {
			result.Problems = append(result.Problems, fmt.Sprintf("closed row %s has invalid record boundary", row.ID))
		}
		if !original.Valid.Overlaps(plan.Correction.Valid) {
			result.Problems = append(result.Problems, fmt.Sprintf("closed row %s does not overlap correction", row.ID))
		}
	}
	createdIDs := make(map[string]struct{})
	for _, row := range plan.Created {
		if _, duplicate := createdIDs[row.ID]; duplicate {
			result.Problems = append(result.Problems, fmt.Sprintf("created row %s is repeated", row.ID))
		}
		createdIDs[row.ID] = struct{}{}
		if row.Key != plan.Key || row.Recorded.From != plan.RecordedAt || !row.Recorded.To.Infinite {
			result.Problems = append(result.Problems, fmt.Sprintf("created row %s has invalid key or record interval", row.ID))
		}
	}
	if _, err := Apply(before, plan); err != nil {
		result.Problems = append(result.Problems, err.Error())
	}
	result.Valid = len(result.Problems) == 0
	return result
}
