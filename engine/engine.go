package engine

import (
	"fmt"
	"os"
	"sort"

	"intervalbank/audit"
	"intervalbank/query"
	"intervalbank/temporal"
	"intervalbank/tx"
	"intervalbank/write"
)

type Engine struct {
	directory string
	database  *tx.Database
}

func Open(directory string) (*Engine, error) {
	database, err := tx.Open(directory)
	if err != nil {
		return nil, err
	}
	return &Engine{directory: directory, database: database}, nil
}

func (e *Engine) Correct(request tx.GroupRequest) (tx.Result, error) {
	return e.database.Commit(request)
}

func (e *Engine) Query(key string, validAt, recordedAt int64) (query.Result, error) {
	return query.Point(e.database.Snapshot(), key, validAt, recordedAt)
}

func (e *Engine) QueryReference(key string, validAt, recordedAt int64) (query.Result, error) {
	snapshot := e.database.Snapshot()
	return query.PointReference(snapshot.Rows, snapshot.Ledger, snapshot.Sequence, key, validAt, recordedAt)
}

func (e *Engine) Range(key string, valid temporal.Interval, recordedAt int64) ([]query.Segment, error) {
	return query.Range(e.database.Snapshot(), key, valid, recordedAt)
}

func (e *Engine) Compare(key string, validAt, leftRecordedAt, rightRecordedAt int64) (query.Difference, error) {
	return query.Compare(e.database.Snapshot(), key, validAt, leftRecordedAt, rightRecordedAt)
}

func (e *Engine) History(key string) []temporal.Row {
	snapshot := e.database.Snapshot()
	var rows []temporal.Row
	for _, row := range snapshot.Rows {
		if key == "" || row.Key == key {
			rows = append(rows, row.Clone())
		}
	}
	temporal.SortRows(rows)
	return rows
}

func (e *Engine) Changes(key string) any {
	return e.database.Snapshot().Ledger.ChangesForKey(key)
}

func (e *Engine) Timeline(key string, recordedAt int64) ([]query.TimelineSegment, error) {
	return query.Timeline(e.database.Snapshot(), key, recordedAt)
}

func (e *Engine) RecordedTimeline(key string, validAt int64) ([]query.RecordedSegment, error) {
	return query.RecordedTimeline(e.database.Snapshot(), key, validAt)
}

func (e *Engine) CompareRange(key string, valid temporal.Interval, leftAt, rightAt int64) ([]query.RangeDifference, error) {
	return query.CompareRange(e.database.Snapshot(), key, valid, leftAt, rightAt)
}

// JoinAt joins two keys at one shared valid instant and one shared recorded
// instant, returning segments plus generation and provenance evidence.
func (e *Engine) JoinAt(leftKey, rightKey string, validAt, recordedAt int64, semantics query.JoinSemantics) (query.JoinOutput, error) {
	return query.JoinAt(e.database.Snapshot(), leftKey, rightKey, validAt, recordedAt, semantics)
}

// JoinRange joins two keys over one shared valid range at one shared recorded
// instant, chosen inner or left semantics.
func (e *Engine) JoinRange(leftKey, rightKey string, valid temporal.Interval, recordedAt int64, semantics query.JoinSemantics) (query.JoinOutput, error) {
	return query.JoinRange(e.database.Snapshot(), leftKey, rightKey, valid, recordedAt, semantics)
}

func (e *Engine) Proof(rowID string) (audit.RowProof, error) {
	snapshot := e.database.Snapshot()
	return audit.ProveRow(snapshot.Rows, snapshot.Ledger, rowID)
}

func (e *Engine) Export(path string) (tx.ExportSummary, error) {
	envelope, err := e.database.Export(path)
	if err != nil {
		return tx.ExportSummary{}, err
	}
	return tx.SummarizeExport(envelope), nil
}

func (e *Engine) Journal() (tx.JournalReport, error) {
	return e.database.InspectJournal()
}

func (e *Engine) ValidateState() tx.StateValidation {
	return e.database.Validate()
}

type VerifyReport struct {
	Healthy     bool                    `json:"healthy"`
	Audit       audit.Report            `json:"audit"`
	Consistency audit.ConsistencyReport `json:"consistency"`
	Equivalence query.EquivalenceReport `json:"equivalence"`
	Problems    []string                `json:"problems,omitempty"`
}

func (e *Engine) Verify() VerifyReport {
	snapshot := e.database.Snapshot()
	report := VerifyReport{
		Audit:       audit.Inspect(snapshot.Rows, snapshot.Ledger),
		Consistency: audit.CheckConsistency(snapshot.Rows, snapshot.Ledger),
		Equivalence: query.VerifyPoints(snapshot),
	}
	if err := write.ValidateRows(snapshot.Rows); err != nil {
		report.Problems = append(report.Problems, err.Error())
	}
	if err := snapshot.Index.ValidateAgainst(snapshot.Rows); err != nil {
		report.Problems = append(report.Problems, err.Error())
	}
	if !report.Audit.Healthy {
		report.Problems = append(report.Problems, report.Audit.Problems...)
	}
	if !report.Consistency.Healthy {
		for _, finding := range report.Consistency.Findings {
			report.Problems = append(report.Problems, finding.Code+": "+finding.Description)
		}
	}
	if !report.Equivalence.Healthy {
		report.Problems = append(report.Problems, report.Equivalence.Problems...)
	}
	report.Healthy = len(report.Problems) == 0
	return report
}

func (e *Engine) Checkpoint() (map[string]any, error) {
	digest, err := e.database.Checkpoint()
	if err != nil {
		return nil, err
	}
	state := e.database.DurableState()
	return map[string]any{"sequence": state.Sequence, "audit_root": state.Ledger.Root(), "digest": digest, "rows": len(state.Rows)}, nil
}

func (e *Engine) Reopen() error { return e.database.Reload() }

func (e *Engine) LoadLegacyV1(path, requestID string) (tx.Result, error) {
	file, err := os.Open(path)
	if err != nil {
		return tx.Result{}, err
	}
	defer file.Close()
	rows, err := temporal.DecodeLegacyV1(file, requestID, "legacy-import", 1)
	if err != nil {
		return tx.Result{}, err
	}
	return e.database.InstallLegacy(requestID, rows)
}

func (e *Engine) Explain(rowID string) ([]temporal.Row, error) {
	return audit.ExplainParents(e.database.Snapshot().Rows, rowID)
}

func (e *Engine) Stats() map[string]any {
	state := e.database.DurableState()
	keys := make(map[string]int)
	current := 0
	for _, row := range state.Rows {
		keys[row.Key]++
		if row.Current() {
			current++
		}
	}
	names := make([]string, 0, len(keys))
	for key := range keys {
		names = append(names, key)
	}
	sort.Strings(names)
	return map[string]any{
		"sequence": state.Sequence, "last_recorded_at": state.LastRecordedAt,
		"rows": len(state.Rows), "current_rows": current, "keys": names,
		"audit_root": state.Ledger.Root(), "requests": len(state.Requests),
	}
}

func MakeCorrection(key string, from int64, to *int64, value []byte, tombstone bool, reason string, attributes map[string]string) (write.Correction, error) {
	bound := temporal.Infinity()
	if to != nil {
		bound = temporal.Finite(*to)
	}
	correction, err := write.NewCorrection(key, from, bound, value, reason)
	if err != nil {
		return write.Correction{}, err
	}
	correction.Tombstone = tombstone
	correction.Attributes = attributes
	return correction, nil
}

func ParseInterval(from int64, to *int64) (temporal.Interval, error) {
	bound := temporal.Infinity()
	if to != nil {
		bound = temporal.Finite(*to)
	}
	return temporal.NewInterval(from, bound)
}

func (e *Engine) Directory() string { return e.directory }

func RequireFile(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.IsDir() {
		return fmt.Errorf("%s is a directory", path)
	}
	return nil
}
