package write

import (
	"encoding/json"
	"reflect"
	"testing"

	"intervalbank/temporal"
)

func correction(t *testing.T, key string, from, to int64, value string) Correction {
	t.Helper()
	item, err := NewCorrection(key, from, temporal.Finite(to), json.RawMessage(value), "test")
	if err != nil {
		t.Fatal(err)
	}
	return item
}

func TestMiddleCorrectionClosesAndCarriesBothSides(t *testing.T) {
	seed, err := PlanCorrection(nil, correction(t, "k", 0, 100, `"old"`), 10, 1, "tx1", "r1")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := Apply(nil, seed)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := PlanCorrection(rows, correction(t, "k", 20, 40, `"new"`), 20, 2, "tx2", "r2")
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Closed) != 1 || len(plan.Created) != 3 {
		t.Fatalf("expected one closure and three fragments, got %d/%d", len(plan.Closed), len(plan.Created))
	}
	rows, err = Apply(rows, plan)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 4 {
		t.Fatalf("expected historical source plus three current rows, got %d", len(rows))
	}
	for _, point := range []int64{0, 19, 20, 39, 40, 99} {
		visible := 0
		for _, row := range rows {
			if row.Visible(point, 20) {
				visible++
			}
		}
		if visible != 1 {
			t.Fatalf("point %d has %d visible rows", point, visible)
		}
	}
}

func TestAdjacentEqualRowsCoalesce(t *testing.T) {
	rows := []temporal.Row{
		{ID: "a", Key: "k", Valid: temporal.MustInterval(0, temporal.Finite(10)), Recorded: temporal.MustInterval(1, temporal.Infinity()), Value: temporal.MustValue(`1`), Sequence: 1, Transaction: "t", RequestID: "r"},
		{ID: "b", Key: "k", Valid: temporal.MustInterval(10, temporal.Finite(20)), Recorded: temporal.MustInterval(1, temporal.Infinity()), Value: temporal.MustValue(`1`), Sequence: 1, Transaction: "t", RequestID: "r"},
	}
	plan, err := PlanCorrection(rows, correction(t, "k", 5, 15, `1`), 2, 2, "t2", "r2")
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Created) != 1 || plan.Created[0].Valid != temporal.MustInterval(0, temporal.Finite(20)) {
		t.Fatalf("expected canonical merged row, got %#v", plan.Created)
	}
}

func TestCandidatesProduceIdenticalPlanToFullScan(t *testing.T) {
	base, err := PlanCorrection(nil, correction(t, "k", 0, 100, `"old"`), 10, 1, "tx1", "r1")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := Apply(nil, base)
	if err != nil {
		t.Fatal(err)
	}
	// An interleaved key must never leak into the candidate plan.
	other, err := PlanCorrection(rows, correction(t, "z", 0, 100, `"unrelated"`), 11, 2, "tx2", "r2")
	if err != nil {
		t.Fatal(err)
	}
	rows, err = Apply(rows, other)
	if err != nil {
		t.Fatal(err)
	}
	correction := correction(t, "k", 20, 40, `"new"`)
	full, err := PlanCorrection(rows, correction, 30, 3, "tx3", "r3")
	if err != nil {
		t.Fatal(err)
	}
	var candidates []temporal.Row
	for _, row := range rows {
		if row.Key == "k" && row.Current() {
			candidates = append(candidates, row.Clone())
		}
	}
	indexed, err := PlanCorrectionFromCandidates(candidates, correction, 30, 3, "tx3", "r3")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(full, indexed) {
		t.Fatalf("candidate plan differs from full scan\n full=%#v\n indexed=%#v", full, indexed)
	}
}
