package write

import (
	"encoding/json"
	"errors"
	"testing"

	"intervalbank/temporal"
)

func guardedCorrection(t *testing.T, key string, from, to int64, precondition Precondition) Correction {
	t.Helper()
	correction, err := NewCorrection(key, from, temporal.Finite(to), json.RawMessage(`1`), "test")
	if err != nil {
		t.Fatal(err)
	}
	correction.Precondition = precondition
	return correction
}

func seedRows(t *testing.T) []temporal.Row {
	t.Helper()
	plan, err := PlanCorrection(nil, correction(t, "k", 0, 100, `"old"`), 10, 1, "tx1", "r1")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := Apply(nil, plan)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestPreconditionRejectsMutuallyExclusiveExpectations(t *testing.T) {
	precondition := Precondition{ExpectedRowID: "row-1", ExpectMissing: true}
	if err := precondition.Validate(); err == nil {
		t.Fatal("expected validation error for combined expectations")
	}
}

func TestExpectMissingPassesOnEmptyInterval(t *testing.T) {
	rows := seedRows(t)
	// The seed covers [0,100) for key k; a different key has nothing current.
	request := guardedCorrection(t, "other", 0, 50, Precondition{ExpectMissing: true})
	if err := CheckPreconditions(rows, []Correction{request}); err != nil {
		t.Fatalf("unexpected conflict: %v", err)
	}
	// A non-overlapping interval on the same key also satisfies absence.
	request = guardedCorrection(t, "k", 200, 300, Precondition{ExpectMissing: true})
	if err := CheckPreconditions(rows, []Correction{request}); err != nil {
		t.Fatalf("unexpected conflict outside the seeded interval: %v", err)
	}
}

func TestExpectMissingReportsConflictingRowIDs(t *testing.T) {
	rows := seedRows(t)
	request := guardedCorrection(t, "k", 10, 20, Precondition{ExpectMissing: true})
	err := CheckPreconditions(rows, []Correction{request})
	if err == nil {
		t.Fatal("expected a missing-condition conflict")
	}
	var conflict *ConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("expected *ConflictError, got %T: %v", err, err)
	}
	if conflict.Key != "k" || conflict.Kind != "missing" || len(conflict.ActualIDs) != 1 {
		t.Fatalf("unexpected conflict detail: %#v", conflict)
	}
}

func TestExpectedRowIDMatchesCurrentOverlap(t *testing.T) {
	rows := seedRows(t)
	rowID := rows[0].ID
	request := guardedCorrection(t, "k", 10, 20, Precondition{ExpectedRowID: rowID})
	if err := CheckPreconditions(rows, []Correction{request}); err != nil {
		t.Fatalf("expected the bound row identity to match: %v", err)
	}
}

func TestExpectedRowIDFailsWhenAnotherRowCoversTheInterval(t *testing.T) {
	rows := seedRows(t)
	request := guardedCorrection(t, "k", 10, 20, Precondition{ExpectedRowID: "row-that-never-existed"})
	err := CheckPreconditions(rows, []Correction{request})
	var conflict *ConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("expected *ConflictError, got %T: %v", err, err)
	}
	if conflict.Kind != "row_identity" || conflict.ExpectedID != "row-that-never-existed" {
		t.Fatalf("unexpected conflict detail: %#v", conflict)
	}
	if len(conflict.ActualIDs) != 1 || conflict.ActualIDs[0] != rows[0].ID {
		t.Fatalf("conflict must name the actual current row: %#v", conflict)
	}
}

func TestExpectedRowIDFailsWhenRowNoLongerCoversInterval(t *testing.T) {
	rows := seedRows(t)
	rowID := rows[0].ID
	// The bound identity is genuine, but the guarded interval is elsewhere.
	request := guardedCorrection(t, "k", 200, 300, Precondition{ExpectedRowID: rowID})
	err := CheckPreconditions(rows, []Correction{request})
	var conflict *ConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("expected *ConflictError, got %T: %v", err, err)
	}
	if conflict.Kind != "row_identity" || len(conflict.ActualIDs) != 0 {
		t.Fatalf("expected no current overlaps to be listed: %#v", conflict)
	}
}

func TestCurrentTombstoneCountsAsPresentForMissing(t *testing.T) {
	plan, err := PlanCorrection(nil, correction(t, "k", 0, 100, `null`), 10, 1, "tx1", "r1")
	if err != nil {
		t.Fatal(err)
	}
	plan.Created[0].Tombstone = true
	rows, err := Apply(nil, plan)
	if err != nil {
		t.Fatal(err)
	}
	request := guardedCorrection(t, "k", 10, 20, Precondition{ExpectMissing: true})
	var conflict *ConflictError
	if err := CheckPreconditions(rows, []Correction{request}); !errors.As(err, &conflict) {
		t.Fatalf("tombstone fragment must still block an absence guard, got %v", err)
	}
}

func TestCheckPreconditionsStopsAtFirstFailingCorrection(t *testing.T) {
	rows := seedRows(t)
	good := guardedCorrection(t, "other", 0, 10, Precondition{ExpectMissing: true})
	bad := guardedCorrection(t, "k", 0, 10, Precondition{ExpectMissing: true})
	err := CheckPreconditions(rows, []Correction{good, bad})
	var conflict *ConflictError
	if !errors.As(err, &conflict) || conflict.Key != "k" {
		t.Fatalf("expected the failing key to be reported, got %v", err)
	}
}
