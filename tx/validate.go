package tx

import (
	"fmt"
	"sort"

	"intervalbank/audit"
	"intervalbank/index"
	"intervalbank/query"
	"intervalbank/write"
)

type StateValidation struct {
	Healthy     bool                    `json:"healthy"`
	Sequence    uint64                  `json:"sequence"`
	Rows        int                     `json:"rows"`
	Requests    int                     `json:"requests"`
	AuditRoot   string                  `json:"audit_root"`
	Problems    []string                `json:"problems,omitempty"`
	Consistency audit.ConsistencyReport `json:"consistency"`
	Equivalence query.EquivalenceReport `json:"equivalence"`
}

func ValidateDurableState(state DurableState) StateValidation {
	report := StateValidation{
		Healthy: true, Sequence: state.Sequence, Rows: len(state.Rows), Requests: len(state.Requests),
		AuditRoot: state.Ledger.Root(), Consistency: audit.CheckConsistency(state.Rows, &state.Ledger),
	}
	if err := validateState(state); err != nil {
		report.Problems = append(report.Problems, err.Error())
	}
	idx, err := index.Build(state.Rows, state.Sequence)
	if err != nil {
		report.Problems = append(report.Problems, err.Error())
	} else {
		if err := idx.ValidateAgainst(state.Rows); err != nil {
			report.Problems = append(report.Problems, err.Error())
		}
		report.Equivalence = query.VerifyPoints(query.Snapshot{Rows: state.Rows, Index: idx, Ledger: state.Ledger.Clone(), Sequence: state.Sequence})
		if !report.Equivalence.Healthy {
			report.Problems = append(report.Problems, report.Equivalence.Problems...)
		}
	}
	if !report.Consistency.Healthy {
		for _, finding := range report.Consistency.Findings {
			report.Problems = append(report.Problems, finding.Code+": "+finding.Description)
		}
	}
	if err := write.ValidateRows(state.Rows); err != nil {
		report.Problems = append(report.Problems, err.Error())
	}
	seenDigests := make(map[string]string)
	for requestID, record := range state.Requests {
		if prior, exists := seenDigests[record.Digest]; exists && prior != requestID {
			report.Problems = append(report.Problems, fmt.Sprintf("requests %q and %q share digest %s", prior, requestID, record.Digest))
		}
		seenDigests[record.Digest] = requestID
		if record.Result.Sequence > state.Sequence || record.Result.AuditRoot == "" {
			report.Problems = append(report.Problems, fmt.Sprintf("request %q result is outside durable generation", requestID))
		}
	}
	sort.Strings(report.Problems)
	report.Healthy = len(report.Problems) == 0
	return report
}

func (db *Database) Validate() StateValidation {
	db.mu.RLock()
	state := db.state.Clone()
	db.mu.RUnlock()
	return ValidateDurableState(state)
}
