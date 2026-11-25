package audit

import (
	"fmt"

	"intervalbank/temporal"
)

type Report struct {
	Healthy        bool     `json:"healthy"`
	Sequence       uint64   `json:"sequence"`
	Root           string   `json:"root"`
	RowCount       int      `json:"row_count"`
	CurrentRows    int      `json:"current_rows"`
	HistoricalRows int      `json:"historical_rows"`
	Keys           int      `json:"keys"`
	Problems       []string `json:"problems,omitempty"`
}

func Inspect(rows []temporal.Row, ledger *Ledger) Report {
	report := Report{Healthy: true, RowCount: len(rows), Root: ledger.Root(), Sequence: ledger.LastSequence()}
	keys := make(map[string]struct{})
	ids := make(map[string]struct{})
	for _, row := range rows {
		keys[row.Key] = struct{}{}
		if row.Current() {
			report.CurrentRows++
		} else {
			report.HistoricalRows++
		}
		if err := row.Validate(); err != nil {
			report.Problems = append(report.Problems, err.Error())
		}
		if _, exists := ids[row.ID]; exists {
			report.Problems = append(report.Problems, fmt.Sprintf("duplicate row id %s", row.ID))
		}
		ids[row.ID] = struct{}{}
	}
	report.Keys = len(keys)
	if err := ledger.Validate(); err != nil {
		report.Problems = append(report.Problems, err.Error())
	}
	if err := ValidateLineage(rows); err != nil {
		report.Problems = append(report.Problems, err.Error())
	}
	report.Healthy = len(report.Problems) == 0
	return report
}
