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
