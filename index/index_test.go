package index

import (
	"testing"

	"intervalbank/temporal"
)

func TestNestedIntervalCandidateDoesNotStopEarly(t *testing.T) {
	rows := []temporal.Row{
		{ID: "long", Key: "k", Valid: temporal.MustInterval(0, temporal.Finite(100)), Recorded: temporal.MustInterval(0, temporal.Finite(10)), Value: temporal.MustValue(`1`), Sequence: 1, Transaction: "t1", RequestID: "r1"},
		{ID: "short", Key: "k", Valid: temporal.MustInterval(10, temporal.Finite(20)), Recorded: temporal.MustInterval(10, temporal.Infinity()), Value: temporal.MustValue(`2`), Sequence: 2, Transaction: "t2", RequestID: "r2"},
		{ID: "later", Key: "k", Valid: temporal.MustInterval(30, temporal.Finite(40)), Recorded: temporal.MustInterval(10, temporal.Infinity()), Value: temporal.MustValue(`3`), Sequence: 2, Transaction: "t2", RequestID: "r2"},
	}
	idx, err := Build(rows, 2)
	if err != nil {
		t.Fatal(err)
	}
	candidates := idx.PointCandidates("k", 50, 5)
	if len(candidates) != 1 || candidates[0] != 0 {
		t.Fatalf("nested lookup lost long interval: %v", candidates)
	}
}

func TestCurrentRowsReturnsOnlyCurrentVersionsForKey(t *testing.T) {
	rows := []temporal.Row{
		{ID: "current", Key: "k", Valid: temporal.MustInterval(0, temporal.Finite(10)), Recorded: temporal.MustInterval(1, temporal.Infinity()), Value: temporal.MustValue(`1`), Sequence: 1, Transaction: "t", RequestID: "r"},
		{ID: "closed", Key: "k", Valid: temporal.MustInterval(0, temporal.Finite(10)), Recorded: temporal.MustInterval(1, temporal.Finite(2)), Value: temporal.MustValue(`2`), Sequence: 1, Transaction: "t", RequestID: "r"},
		{ID: "other", Key: "other", Valid: temporal.MustInterval(5, temporal.Finite(10)), Recorded: temporal.MustInterval(1, temporal.Infinity()), Value: temporal.MustValue(`3`), Sequence: 1, Transaction: "t", RequestID: "r"},
	}
	idx, err := Build(rows, 2)
	if err != nil {
		t.Fatal(err)
	}
	got, err := idx.CurrentRows(rows, "k")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != "current" {
		t.Fatalf("expected only the current k row, got %#v", got)
	}
	if _, err := idx.CurrentRows(rows[:2], "k"); err == nil {
		t.Fatalf("row slice shorter than index generation was accepted")
	}
}
