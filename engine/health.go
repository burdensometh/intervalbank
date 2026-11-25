package engine

import (
	"os"
	"path/filepath"
	"time"
)

type Health struct {
	Healthy       bool     `json:"healthy"`
	CheckedUnixNS int64    `json:"checked_unix_ns"`
	Directory     string   `json:"directory"`
	Sequence      uint64   `json:"sequence"`
	AuditRoot     string   `json:"audit_root"`
	JournalBytes  int64    `json:"journal_bytes"`
	Checkpoint    bool     `json:"checkpoint"`
	Problems      []string `json:"problems,omitempty"`
}

// Health combines durable-file reachability with the full state validator.
// It never modifies the database and does not infer health from file presence
// alone.
func (e *Engine) Health() Health {
	report := Health{Healthy: true, CheckedUnixNS: time.Now().UnixNano(), Directory: e.directory}
	state := e.database.DurableState()
	report.Sequence = state.Sequence
	report.AuditRoot = state.Ledger.Root()
	if info, err := os.Stat(filepath.Join(e.directory, "journal.jsonl")); err != nil {
		report.Problems = append(report.Problems, err.Error())
	} else {
		report.JournalBytes = info.Size()
	}
	if _, err := os.Stat(filepath.Join(e.directory, "checkpoint.json")); err == nil {
		report.Checkpoint = true
	} else if !os.IsNotExist(err) {
		report.Problems = append(report.Problems, err.Error())
	}
	validation := e.database.Validate()
	if !validation.Healthy {
		report.Problems = append(report.Problems, validation.Problems...)
	}
	report.Healthy = len(report.Problems) == 0
	return report
}
