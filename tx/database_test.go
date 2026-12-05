package tx

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"intervalbank/query"
	"intervalbank/temporal"
	"intervalbank/write"
)

func testCorrection(t *testing.T, key string, from, to int64, value string) write.Correction {
	t.Helper()
	correction, err := write.NewCorrection(key, from, temporal.Finite(to), json.RawMessage(value), "test")
	if err != nil {
		t.Fatal(err)
	}
	return correction
}

func TestRecoveryIgnoresPreparedAndAppliesCommitMarker(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	db, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Commit(GroupRequest{RequestID: "prepare-only", RecordedAt: 10, Corrections: []write.Correction{testCorrection(t, "a", 0, 10, `1`)}, Fault: FaultAfterPrepare})
	if err == nil {
		t.Fatalf("expected injected prepare interruption")
	}
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 0 || len(reopened.state.Rows) != 0 {
		t.Fatalf("prepare-only frame became visible: %#v", reopened.state)
	}
	_, err = reopened.Commit(GroupRequest{RequestID: "committed", RecordedAt: 20, Corrections: []write.Correction{testCorrection(t, "a", 0, 10, `2`)}, Fault: FaultAfterCommitMarker})
	if err == nil {
		t.Fatalf("expected injected post-commit interruption")
	}
	reopened, err = Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 1 {
		t.Fatalf("commit marker was not recovered: %d", reopened.state.Sequence)
	}
	result, err := query.Point(reopened.Snapshot(), "a", 5, 20)
	if err != nil || !result.Found || result.Row.Value.String() != `2` {
		t.Fatalf("unexpected recovered result %#v, %v", result, err)
	}
}

func TestGroupCommitAndIdempotentReplay(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	request := GroupRequest{RequestID: "group", RecordedAt: 10, Corrections: []write.Correction{
		testCorrection(t, "a", 0, 10, `1`), testCorrection(t, "b", 0, 10, `2`),
	}}
	first, err := db.Commit(request)
	if err != nil {
		t.Fatal(err)
	}
	second, err := db.Commit(request)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Replayed || second.Transaction != first.Transaction || db.state.Sequence != 1 {
		t.Fatalf("idempotent replay changed transaction: %#v %#v", first, second)
	}
	changed := request
	changed.Corrections = []write.Correction{testCorrection(t, "a", 0, 10, `3`)}
	if _, err := db.Commit(changed); err == nil {
		t.Fatalf("request identity reuse with new input must fail")
	}
}

func TestCheckpointThenJournalTail(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	db, _ := Open(directory)
	if _, err := db.Commit(GroupRequest{RequestID: "one", RecordedAt: 10, Corrections: []write.Correction{testCorrection(t, "a", 0, 10, `1`)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "two", RecordedAt: 20, Corrections: []write.Correction{testCorrection(t, "b", 0, 10, `2`)}}); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 2 || len(reopened.state.Rows) != 2 {
		t.Fatalf("checkpoint tail recovery failed: seq=%d rows=%d", reopened.state.Sequence, len(reopened.state.Rows))
	}
}

func TestLegacyJournalV1Replay(t *testing.T) {
	records := []LegacyJournalRecord{
		{Format: LegacyJournalV1, Sequence: 1, RequestID: "old-1", RecordedAt: 10, Corrections: []LegacyJournalCorrection{{Key: "a", ValidFrom: 0, ValidThrough: 9, Value: json.RawMessage(`1`)}}},
		{Format: LegacyJournalV1, Sequence: 2, RequestID: "old-2", RecordedAt: 20, Corrections: []LegacyJournalCorrection{{Key: "a", ValidFrom: 2, ValidThrough: 3, Value: json.RawMessage(`2`)}}},
	}
	var encoded bytes.Buffer
	if err := EncodeLegacyJournalV1(&encoded, records); err != nil {
		t.Fatal(err)
	}
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReplayLegacyJournalV1(&encoded, db); err != nil {
		t.Fatal(err)
	}
	before, _ := query.Point(db.Snapshot(), "a", 2, 15)
	after, _ := query.Point(db.Snapshot(), "a", 2, 25)
	if before.Row.Value.String() != `1` || after.Row.Value.String() != `2` {
		t.Fatalf("legacy journal views before=%#v after=%#v", before, after)
	}
}

// seedSparseHistory builds several keys with disjoint current segments so
// candidate planning must still see every current version for a key.
func seedSparseHistory(t *testing.T, db *Database) {
	t.Helper()
	for i, key := range []string{"alpha", "beta", "gamma"} {
		recorded := int64(10 + i*10)
		request := GroupRequest{RequestID: "seed-" + key, RecordedAt: recorded, Corrections: []write.Correction{
			testCorrection(t, key, 0, 20, `0`),
		}}
		if _, err := db.Commit(request); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
	}
	// Split alpha into several current segments through revisions.
	for i, span := range []struct{ from, to int64 }{{2, 4}, {6, 8}, {10, 12}, {14, 16}} {
		request := GroupRequest{RequestID: fmt.Sprintf("split-alpha-%d", i), RecordedAt: int64(100 + i), Corrections: []write.Correction{
			testCorrection(t, "alpha", span.from, span.to, `1`),
		}}
		if _, err := db.Commit(request); err != nil {
			t.Fatalf("split %d: %v", i, err)
		}
	}
}

func TestCandidatePlannerMatchesExhaustivePlanner(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	seedSparseHistory(t, db)
	rows := db.DurableState().Rows
	candidates, err := db.index.CurrentRows(rows, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	correction := testCorrection(t, "alpha", 3, 15, `2`)
	exhaustive, err := write.PlanCorrection(rows, correction, 500, 20, "tx", "req")
	if err != nil {
		t.Fatal(err)
	}
	indexed, err := write.PlanCorrectionFromCandidates(candidates, correction, 500, 20, "tx", "req")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(exhaustive, indexed) {
		t.Fatalf("candidate plan differs from exhaustive plan\n exhaustive=%#v\n indexed=%#v", exhaustive, indexed)
	}
	// Applying either plan must yield the same final row order.
	left, err := write.Apply(rows, exhaustive)
	if err != nil {
		t.Fatal(err)
	}
	right, err := write.Apply(rows, indexed)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(left, right) {
		t.Fatalf("applied plans differ")
	}
	temporal.SortRows(left)
	temporal.SortRows(right)
	if !reflect.DeepEqual(left, right) {
		t.Fatalf("final row order differs")
	}
}

func TestCandidatePlannerRejectsStaleOrForeignRows(t *testing.T) {
	rows := []temporal.Row{
		{ID: "a", Key: "k", Valid: temporal.MustInterval(0, temporal.Finite(10)), Recorded: temporal.MustInterval(1, temporal.Infinity()), Value: temporal.MustValue(`1`), Sequence: 1, Transaction: "t", RequestID: "r"},
		{ID: "b", Key: "other", Valid: temporal.MustInterval(0, temporal.Finite(10)), Recorded: temporal.MustInterval(1, temporal.Infinity()), Value: temporal.MustValue(`1`), Sequence: 1, Transaction: "t", RequestID: "r"},
		{ID: "c", Key: "k", Valid: temporal.MustInterval(0, temporal.Finite(10)), Recorded: temporal.MustInterval(1, temporal.Finite(2)), Value: temporal.MustValue(`1`), Sequence: 1, Transaction: "t", RequestID: "r"},
	}
	correction := testCorrection(t, "k", 2, 5, `2`)
	if _, err := write.PlanCorrectionFromCandidates([]temporal.Row{rows[1]}, correction, 5, 2, "t2", "r2"); err == nil {
		t.Fatalf("foreign-key candidate accepted")
	}
	if _, err := write.PlanCorrectionFromCandidates([]temporal.Row{rows[2]}, correction, 5, 2, "t2", "r2"); err == nil {
		t.Fatalf("historical candidate accepted")
	}
	if _, err := write.PlanCorrectionFromCandidates([]temporal.Row{rows[0], rows[0]}, correction, 5, 2, "t2", "r2"); err == nil {
		t.Fatalf("duplicate candidate accepted")
	}
}

func TestStaleCandidatesAreReplannedNotPublished(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{testCorrection(t, "a", 0, 10, `1`)}}); err != nil {
		t.Fatal(err)
	}
	// Force a concurrent commit to land between candidate capture and the
	// exclusive re-check of the first optimistic attempt.
	fired := false
	db.testHook = func() {
		if fired {
			return
		}
		fired = true
		if _, err := db.Commit(GroupRequest{RequestID: "concurrent", RecordedAt: 20, Corrections: []write.Correction{testCorrection(t, "a", 0, 10, `2`)}}); err != nil {
			t.Errorf("concurrent commit: %v", err)
		}
	}
	defer func() { db.testHook = nil }()
	result, err := db.Commit(GroupRequest{RequestID: "late", RecordedAt: 30, Corrections: []write.Correction{testCorrection(t, "a", 0, 10, `3`)}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Sequence != 3 {
		t.Fatalf("late commit sequence = %d, want 3", result.Sequence)
	}
	point, err := query.Point(db.Snapshot(), "a", 5, 35)
	if err != nil || !point.Found || point.Row.Value.String() != `3` {
		t.Fatalf("late commit did not publish from fresh candidates: %#v %v", point, err)
	}
	// The stale `2` version must have been closed, not treated as current.
	for _, row := range db.DurableState().Rows {
		if row.Key == "a" && row.Current() && row.Value.String() == `2` {
			t.Fatalf("stale candidate row remained current")
		}
	}
	report := ValidateDurableState(db.DurableState())
	if !report.Healthy {
		t.Fatalf("state unhealthy after stale-candidate retry: %#v", report.Problems)
	}
}

func TestConcurrentExpectedSequenceAdmitsExactlyOneCommit(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{testCorrection(t, "base", 0, 10, `1`)}}); err != nil {
		t.Fatal(err)
	}
	base := db.DurableState().Sequence
	const writers = 8
	var wg sync.WaitGroup
	var successes int32
	var conflicts int32
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			expected := base
			request := GroupRequest{
				RequestID: fmt.Sprintf("race-%d", i), RecordedAt: int64(100 + i),
				ExpectedSeq: &expected,
				Corrections: []write.Correction{testCorrection(t, fmt.Sprintf("race-key-%d", i), 0, 10, `2`)},
			}
			if _, err := db.Commit(request); err != nil {
				atomic.AddInt32(&conflicts, 1)
				return
			}
			atomic.AddInt32(&successes, 1)
		}(i)
	}
	wg.Wait()
	if successes != 1 || conflicts != writers-1 {
		t.Fatalf("expected exactly one winner, got %d successes and %d conflicts", successes, conflicts)
	}
	if db.DurableState().Sequence != base+1 {
		t.Fatalf("sequence advanced by %d, want 1", db.DurableState().Sequence-base)
	}
	report := ValidateDurableState(db.DurableState())
	if !report.Healthy {
		t.Fatalf("state unhealthy after concurrent conflict test: %#v", report.Problems)
	}
}
