package tx

import (
	"errors"
	"path/filepath"
	"testing"

	"intervalbank/query"
	"intervalbank/write"
)

func withPrecondition(correction write.Correction, precondition write.Precondition) write.Correction {
	correction.Precondition = precondition
	return correction
}

func currentRowID(t *testing.T, db *Database, key string, validAt int64) string {
	t.Helper()
	result, err := query.Point(db.Snapshot(), key, validAt, db.state.LastRecordedAt+1)
	if err != nil || result.Row == nil {
		t.Fatalf("expected a current row for %q at %d: %#v %v", key, validAt, result, err)
	}
	return result.Row.ID
}

func TestPreconditionConflictAbortsWholeGroupWithNoEffect(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	db, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{
		testCorrection(t, "a", 0, 100, `1`),
		testCorrection(t, "b", 0, 100, `2`),
	}}); err != nil {
		t.Fatal(err)
	}
	rowA := currentRowID(t, db, "a", 5)

	// One guard binds a stale identity while the other guard would pass; the
	// whole group must be rejected and leave no durable trace behind.
	request := GroupRequest{RequestID: "guard-group", RecordedAt: 20, Corrections: []write.Correction{
		withPrecondition(testCorrection(t, "a", 0, 50, `9`), write.Precondition{ExpectedRowID: "stale-row-id"}),
		withPrecondition(testCorrection(t, "b", 0, 50, `8`), write.Precondition{ExpectedRowID: rowA}),
	}}
	_, err = db.Commit(request)
	var conflict *write.ConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("expected ConflictError, got %T: %v", err, err)
	}
	if conflict.Key != "a" || conflict.Kind != "row_identity" || conflict.ExpectedID != "stale-row-id" {
		t.Fatalf("conflict must name the failing key and expectation: %#v", conflict)
	}
	if len(conflict.ActualIDs) != 1 || conflict.ActualIDs[0] != rowA {
		t.Fatalf("conflict must identify the actual current row: %#v", conflict)
	}
	if db.state.Sequence != 1 || len(db.state.Requests) != 1 {
		t.Fatalf("aborted group changed durable state: seq=%d requests=%d", db.state.Sequence, len(db.state.Requests))
	}
	report, err := db.InspectJournal()
	if err != nil {
		t.Fatal(err)
	}
	if report.PreparedFrames != 1 || report.CommittedFrames != 1 {
		t.Fatalf("aborted group wrote a journal frame: %#v", report)
	}
	// No business effect: the guarded keys still project their seed values.
	if result, _ := query.Point(db.Snapshot(), "a", 5, 25); result.Row.Value.String() != `1` {
		t.Fatalf("key a changed despite abort: %#v", result)
	}
	if result, _ := query.Point(db.Snapshot(), "b", 5, 25); result.Row.Value.String() != `2` {
		t.Fatalf("key b changed despite abort: %#v", result)
	}

	// The sequence is not consumed: the next valid commit becomes sequence two.
	if _, err := db.Commit(GroupRequest{RequestID: "follow-up", RecordedAt: 30, Corrections: []write.Correction{
		testCorrection(t, "c", 0, 10, `3`),
	}}); err != nil {
		t.Fatal(err)
	}
	if db.state.Sequence != 2 {
		t.Fatalf("expected sequence 2 after aborted group, got %d", db.state.Sequence)
	}
}

func TestExpectMissingConflictIsReportedByKey(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{
		testCorrection(t, "a", 0, 100, `1`),
	}}); err != nil {
		t.Fatal(err)
	}
	_, err = db.Commit(GroupRequest{RequestID: "double-write", RecordedAt: 20, Corrections: []write.Correction{
		withPrecondition(testCorrection(t, "a", 10, 20, `2`), write.Precondition{ExpectMissing: true}),
	}})
	var conflict *write.ConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("expected ConflictError, got %T: %v", err, err)
	}
	if conflict.Key != "a" || conflict.Kind != "missing" || len(conflict.ActualIDs) != 1 {
		t.Fatalf("unexpected conflict detail: %#v", conflict)
	}
}

func TestSatisfiedPreconditionsCommitAtomically(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{
		testCorrection(t, "a", 0, 100, `1`),
	}}); err != nil {
		t.Fatal(err)
	}
	rowA := currentRowID(t, db, "a", 5)
	request := GroupRequest{RequestID: "guarded", RecordedAt: 20, Corrections: []write.Correction{
		withPrecondition(testCorrection(t, "a", 0, 50, `7`), write.Precondition{ExpectedRowID: rowA}),
		withPrecondition(testCorrection(t, "b", 0, 50, `8`), write.Precondition{ExpectMissing: true}),
	}}
	result, err := db.Commit(request)
	if err != nil {
		t.Fatalf("satisfied guards must commit: %v", err)
	}
	if result.Sequence != 2 {
		t.Fatalf("unexpected sequence %d", result.Sequence)
	}
	if got, _ := query.Point(db.Snapshot(), "a", 5, 25); got.Row.Value.String() != `7` {
		t.Fatalf("guarded rewrite of a did not apply: %#v", got)
	}
	if got, _ := query.Point(db.Snapshot(), "b", 5, 25); got.Row.Value.String() != `8` {
		t.Fatalf("absence-checked insert of b did not apply: %#v", got)
	}
}

func TestReplayReturnsOriginalResultAndCannotRebindCondition(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{
		testCorrection(t, "a", 0, 100, `1`),
	}}); err != nil {
		t.Fatal(err)
	}
	rowA := currentRowID(t, db, "a", 5)
	request := GroupRequest{RequestID: "guarded", RecordedAt: 20, Corrections: []write.Correction{
		withPrecondition(testCorrection(t, "a", 0, 50, `7`), write.Precondition{ExpectedRowID: rowA}),
	}}
	first, err := db.Commit(request)
	if err != nil {
		t.Fatal(err)
	}

	// A concurrent rewrite changes the current identity after the original
	// request committed. Replaying the identical request must still return the
	// stored result rather than re-evaluating the guard against the new view.
	secondRow := currentRowID(t, db, "a", 5)
	if _, err := db.Commit(GroupRequest{RequestID: "concurrent", RecordedAt: 30, Corrections: []write.Correction{
		testCorrection(t, "a", 0, 50, `11`),
	}}); err != nil {
		t.Fatal(err)
	}
	replayed, err := db.Commit(request)
	if err != nil {
		t.Fatalf("identical replay must succeed from the request registry: %v", err)
	}
	if !replayed.Replayed || replayed.Transaction != first.Transaction || replayed.AuditRoot != first.AuditRoot {
		t.Fatalf("replay did not return the original receipt: first=%#v replay=%#v", first, replayed)
	}
	if db.state.Sequence != 3 {
		t.Fatalf("replay consumed a sequence: %d", db.state.Sequence)
	}

	// Reusing the request identity with a rebound condition is a digest
	// mismatch, so a retry cannot smuggle a different guard past the registry.
	rebound := GroupRequest{RequestID: "guarded", RecordedAt: 40, Corrections: []write.Correction{
		withPrecondition(testCorrection(t, "a", 0, 50, `12`), write.Precondition{ExpectedRowID: secondRow}),
	}}
	if _, err := db.Commit(rebound); err == nil {
		t.Fatal("request_id reuse with a different precondition must be rejected")
	}

	// The same holds for switching the guard kind without touching the value.
	missing := GroupRequest{RequestID: "guarded", RecordedAt: 50, Corrections: []write.Correction{
		withPrecondition(testCorrection(t, "a", 0, 50, `7`), write.Precondition{ExpectMissing: true}),
	}}
	if _, err := db.Commit(missing); err == nil {
		t.Fatal("request_id reuse with a different guard kind must be rejected")
	}
}

func TestConflictAfterConcurrentCommitFailsAndKeepsLaterCommits(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{
		testCorrection(t, "a", 0, 100, `1`),
	}}); err != nil {
		t.Fatal(err)
	}
	stale := currentRowID(t, db, "a", 5)
	if _, err := db.Commit(GroupRequest{RequestID: "concurrent", RecordedAt: 20, Corrections: []write.Correction{
		testCorrection(t, "a", 0, 50, `2`),
	}}); err != nil {
		t.Fatal(err)
	}
	current := currentRowID(t, db, "a", 5)
	if current == stale {
		t.Fatal("test setup failed: concurrent commit did not change row identity")
	}
	_, err = db.Commit(GroupRequest{RequestID: "late-guard", RecordedAt: 30, Corrections: []write.Correction{
		withPrecondition(testCorrection(t, "a", 0, 50, `3`), write.Precondition{ExpectedRowID: stale}),
	}})
	var conflict *write.ConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("expected ConflictError against the new view, got %T: %v", err, err)
	}
	if len(conflict.ActualIDs) != 1 || conflict.ActualIDs[0] != current {
		t.Fatalf("conflict must name the row that won the race: %#v", conflict)
	}
	// Retrying with the fresh identity succeeds and publishes atomically.
	retry := GroupRequest{RequestID: "late-guard-retry", RecordedAt: 40, Corrections: []write.Correction{
		withPrecondition(testCorrection(t, "a", 0, 50, `3`), write.Precondition{ExpectedRowID: current}),
	}}
	if _, err := db.Commit(retry); err != nil {
		t.Fatalf("retry with the current identity must commit: %v", err)
	}
	if got, _ := query.Point(db.Snapshot(), "a", 5, 45); got.Row.Value.String() != `3` {
		t.Fatalf("retry did not publish: %#v", got)
	}
}
