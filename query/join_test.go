package query

import (
	"reflect"
	"testing"

	"intervalbank/audit"
	"intervalbank/index"
	"intervalbank/temporal"
)

func joinRow(id, key string, from, to int64, value string, recordedFrom int64, tombstone bool) temporal.Row {
	recordedTo := temporal.Infinity()
	return temporal.Row{
		ID: id, Key: key,
		Valid:       temporal.MustInterval(from, temporal.Finite(to)),
		Recorded:    temporal.MustInterval(recordedFrom, recordedTo),
		Value:       temporal.MustValue(value),
		Tombstone:   tombstone,
		Sequence:    1,
		Transaction: "tx",
		RequestID:   "req",
	}
}

func joinSnapshot(t *testing.T, rows []temporal.Row) Snapshot {
	t.Helper()
	ledger := audit.NewLedger()
	receipt, err := audit.BuildReceipt(audit.GenesisRoot, 1, "tx", "req", "digest", 100, nil, len(rows), false)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Append(receipt); err != nil {
		t.Fatal(err)
	}
	idx, err := index.Build(rows, 1)
	if err != nil {
		t.Fatal(err)
	}
	return Snapshot{Rows: rows, Index: idx, Ledger: ledger, Sequence: 1}
}

func TestJoinRangeCutsAtBothSidesAndInnerDropsAbsent(t *testing.T) {
	rows := []temporal.Row{
		joinRow("L1", "left", 0, 40, `"L"`, 1, false),
		joinRow("R1", "right", 10, 20, `"R1"`, 1, false),
		joinRow("R2", "right", 30, 60, `"R2"`, 1, false),
	}
	snapshot := joinSnapshot(t, rows)
	out, err := JoinRange(snapshot, "left", "right", temporal.MustInterval(0, temporal.Finite(60)), 50, JoinInner)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Segments) != 2 {
		t.Fatalf("inner join should keep only matched pieces, got %d: %#v", len(out.Segments), out.Segments)
	}
	first, second := out.Segments[0], out.Segments[1]
	if first.Valid != temporal.MustInterval(10, temporal.Finite(20)) || first.Right.RowID != "R1" {
		t.Fatalf("unexpected first matched piece %#v", first)
	}
	if second.Valid != temporal.MustInterval(30, temporal.Finite(40)) || second.Right.RowID != "R2" {
		t.Fatalf("unexpected second matched piece %#v", second)
	}
	if !first.Matched || !second.Matched || out.Evidence.MatchedSegments != 2 {
		t.Fatalf("matched flags/evidence incorrect: %#v", out.Evidence)
	}
	// Boundaries from both sides must appear: 0,10,20,30,40,60.
	want := []temporal.Interval{
		temporal.MustInterval(0, temporal.Finite(10)),
		temporal.MustInterval(10, temporal.Finite(20)),
		temporal.MustInterval(20, temporal.Finite(30)),
		temporal.MustInterval(30, temporal.Finite(40)),
	}
	left, err := JoinRange(snapshot, "left", "right", temporal.MustInterval(0, temporal.Finite(60)), 50, JoinLeft)
	if err != nil {
		t.Fatal(err)
	}
	if len(left.Segments) != len(want) {
		t.Fatalf("left join must emit every left-present piece, want %d got %d", len(want), len(left.Segments))
	}
	for idx, interval := range want {
		if left.Segments[idx].Valid != interval {
			t.Fatalf("left join piece %d = %s, want %s", idx, left.Segments[idx].Valid, interval)
		}
	}
	// Right side is missing across [0,10) and [20,30); it must be reported absent.
	if left.Segments[0].Right.Present || left.Segments[2].Right.Present {
		t.Fatalf("right side should be absent outside its facts: %#v", left.Segments)
	}
	if !left.Segments[1].Right.Present || !left.Segments[3].Right.Present {
		t.Fatalf("right side should be present where facts exist: %#v", left.Segments)
	}
}

func TestJoinRangeTombstoneSemantics(t *testing.T) {
	rows := []temporal.Row{
		joinRow("L1", "left", 0, 10, `"L"`, 1, false),
		joinRow("Rlive", "right", 0, 10, `"R"`, 1, false),
		joinRow("Rdead", "right", 10, 20, `null`, 1, true),
	}
	snapshot := joinSnapshot(t, rows)
	inner, err := JoinRange(snapshot, "left", "right", temporal.MustInterval(0, temporal.Finite(20)), 50, JoinInner)
	if err != nil {
		t.Fatal(err)
	}
	if len(inner.Segments) != 1 || inner.Segments[0].Valid != temporal.MustInterval(0, temporal.Finite(10)) {
		t.Fatalf("inner join must drop tombstone segments: %#v", inner.Segments)
	}
	left, err := JoinRange(snapshot, "left", "right", temporal.MustInterval(0, temporal.Finite(20)), 50, JoinLeft)
	if err != nil {
		t.Fatal(err)
	}
	if len(left.Segments) != 1 {
		t.Fatalf("left side has a fact only over [0,10), got %#v", left.Segments)
	}
	if !left.Segments[0].Right.Present || !left.Segments[0].Matched {
		t.Fatalf("matched segment should be a live match")
	}
	// Now the left fact covers the tombstone interval too; it must surface the
	// right side as deleted (not merely absent).
	rows[0].Valid = temporal.MustInterval(0, temporal.Finite(20))
	snapshot = joinSnapshot(t, rows)
	left, err = JoinRange(snapshot, "left", "right", temporal.MustInterval(0, temporal.Finite(20)), 50, JoinLeft)
	if err != nil {
		t.Fatal(err)
	}
	if len(left.Segments) != 2 {
		t.Fatalf("want live + tombstone pieces, got %#v", left.Segments)
	}
	if !left.Segments[0].Matched || left.Segments[0].Right.Deleted {
		t.Fatalf("first piece should be a live match: %#v", left.Segments[0])
	}
	if left.Segments[1].Matched || !left.Segments[1].Right.Deleted || left.Segments[1].Right.Present {
		t.Fatalf("second piece should expose a deleted right side: %#v", left.Segments[1])
	}
}

func TestJoinAtBindsOneGenerationAndProvenance(t *testing.T) {
	rows := []temporal.Row{
		joinRow("L1", "left", 0, 100, `{"amount":10}`, 1, false),
		joinRow("R1", "right", 0, 100, `{"currency":"USD"}`, 1, false),
	}
	snapshot := joinSnapshot(t, rows)
	out, err := JoinAt(snapshot, "left", "right", 50, 50, JoinInner)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Segments[0].Matched {
		t.Fatalf("expected a match")
	}
	if out.Evidence.Generation != 1 || out.Evidence.GenerationRoot != snapshot.Ledger.Root() {
		t.Fatalf("evidence must pin one generation: %#v", out.Evidence)
	}
	if out.Evidence.LeftRoot == "" || out.Evidence.RightRoot == "" || out.Evidence.SnapshotDigest == "" {
		t.Fatalf("evidence must include audit roots and snapshot digest: %#v", out.Evidence)
	}
	if !reflect.DeepEqual(out.Evidence.LeftRows, []string{"L1"}) || !reflect.DeepEqual(out.Evidence.RightRows, []string{"R1"}) {
		t.Fatalf("evidence row identities incorrect: %#v", out.Evidence)
	}
	// Point join at an instant where right is absent must honor inner vs left.
	missing := joinRow("L2", "left", 200, 300, `1`, 1, false)
	rows = append(rows, missing)
	snapshot = joinSnapshot(t, rows)
	innerPoint, err := JoinAt(snapshot, "left", "right", 250, 50, JoinInner)
	if err != nil {
		t.Fatal(err)
	}
	if len(innerPoint.Segments) != 0 {
		t.Fatalf("inner point join should drop an unmatched left: %#v", innerPoint.Segments)
	}
	leftPoint, err := JoinAt(snapshot, "left", "right", 250, 50, JoinLeft)
	if err != nil {
		t.Fatal(err)
	}
	if len(leftPoint.Segments) != 1 || leftPoint.Segments[0].Right.Present {
		t.Fatalf("left point join should keep the left and mark right absent: %#v", leftPoint.Segments)
	}
}

func TestJoinReferenceMatchesIndexedPath(t *testing.T) {
	rows := []temporal.Row{
		joinRow("L1", "left", 0, 60, `"L"`, 1, false),
		joinRow("R1", "right", 10, 20, `"R1"`, 1, false),
		joinRow("R2", "right", 30, 40, `"R2"`, 1, false),
		joinRow("Rdead", "right", 40, 50, `null`, 1, true),
	}
	snapshot := joinSnapshot(t, rows)
	for _, semantics := range []JoinSemantics{JoinInner, JoinLeft} {
		indexed, err := JoinRange(snapshot, "left", "right", temporal.MustInterval(0, temporal.Finite(60)), 50, semantics)
		if err != nil {
			t.Fatal(err)
		}
		reference, err := JoinRangeReference(snapshot.Rows, snapshot.Ledger, snapshot.Sequence, "left", "right", temporal.MustInterval(0, temporal.Finite(60)), 50, semantics)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(indexed.Segments, reference.Segments) {
			t.Fatalf("%s: indexed and reference segments differ\nindexed=%#v\nreference=%#v", semantics, indexed.Segments, reference.Segments)
		}
		if indexed.Evidence.MatchedSegments != reference.Evidence.MatchedSegments ||
			!reflect.DeepEqual(indexed.Evidence.LeftRows, reference.Evidence.LeftRows) ||
			!reflect.DeepEqual(indexed.Evidence.RightRows, reference.Evidence.RightRows) {
			t.Fatalf("%s: evidence differs indexed=%#v reference=%#v", semantics, indexed.Evidence, reference.Evidence)
		}
	}
}

func TestJoinRejectsUnknownSemantics(t *testing.T) {
	if _, err := ParseJoinSemantics("outer"); err != nil {
		return
	}
	t.Fatalf("unknown semantics must be rejected")
}
