package tx

import (
	"encoding/json"
	"path/filepath"
	"testing"

	"intervalbank/audit"
	"intervalbank/query"
	"intervalbank/temporal"
	"intervalbank/write"
)

func mergeCorrection(t *testing.T, key string, from, to int64, value string) write.Correction {
	t.Helper()
	correction, err := write.NewCorrection(key, from, temporal.Finite(to), json.RawMessage(value), "test")
	if err != nil {
		t.Fatal(err)
	}
	return correction
}

func mergeInfiniteCorrection(t *testing.T, key string, from int64, value string) write.Correction {
	t.Helper()
	correction, err := write.NewCorrection(key, from, temporal.Infinity(), json.RawMessage(value), "test")
	if err != nil {
		t.Fatal(err)
	}
	return correction
}

func seedBranchWorld(t *testing.T) *Database {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	// Two keys, each one broad current segment: a=[0,100)=1, b=[0,100)=2.
	if _, err := db.Commit(GroupRequest{RequestID: "seed-a", RecordedAt: 10, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 100, `1`)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed-b", RecordedAt: 20, Corrections: []write.Correction{mergeCorrection(t, "b", 0, 100, `2`)}}); err != nil {
		t.Fatal(err)
	}
	return db
}

func currentValue(t *testing.T, db *Database, key string, validAt int64) string {
	t.Helper()
	result, err := query.Point(db.Snapshot(), key, validAt, db.state.LastRecordedAt+1)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Found {
		return "<absent>"
	}
	return result.Row.Value.String()
}

func TestPlanMergeDisjointChangesAutoMerge(t *testing.T) {
	db := seedBranchWorld(t)
	base, err := db.Branch("base")
	if err != nil {
		t.Fatal(err)
	}

	// Left rewrites a=[0,50); right rewrites b only: fully disjoint keys.
	leftDB := openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "left-a", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 50, `10`)}})
	left, err := leftDB.Branch("left")
	if err != nil {
		t.Fatal(err)
	}
	rightDB := openDetached(t)
	mustCommit(t, rightDB, GroupRequest{RequestID: "right-b", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "b", 0, 50, `20`)}})
	right, err := rightDB.Branch("right")
	if err != nil {
		t.Fatal(err)
	}

	plan, err := PlanBranchMerge(base, left, right)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Conflicts) != 0 {
		t.Fatalf("disjoint changes produced conflicts: %#v", plan.Conflicts)
	}
	if len(plan.ChangedKeys) != 2 {
		t.Fatalf("expected two changed keys, got %#v", plan.ChangedKeys)
	}
	sides := map[string]temporal.MergeSide{}
	for _, segment := range plan.Segments {
		sides[segment.Key] = segment.Side
	}
	if sides["a"] != temporal.MergeSideLeft || sides["b"] != temporal.MergeSideRight {
		t.Fatalf("unexpected segment origins: %#v", sides)
	}

	result, err := db.MergeBranches(MergeRequest{RequestID: "merge-1", RecordedAt: 40, Base: base, Left: left, Right: right})
	if err != nil {
		t.Fatal(err)
	}
	if result.NoChanges || len(result.Segments) == 0 {
		t.Fatalf("merge reported no changes: %#v", result)
	}
	if got := currentValue(t, db, "a", 10); got != `10` {
		t.Fatalf("left change missing: a@10=%s", got)
	}
	if got := currentValue(t, db, "a", 60); got != `1` {
		t.Fatalf("base portion of a lost: a@60=%s", got)
	}
	if got := currentValue(t, db, "b", 10); got != `20` {
		t.Fatalf("right change missing: b@10=%s", got)
	}
	if got := currentValue(t, db, "b", 60); got != `2` {
		t.Fatalf("base portion of b lost: b@60=%s", got)
	}
	if report := db.Validate(); !report.Healthy {
		t.Fatalf("post-merge validation failed: %#v", report.Problems)
	}
}

func TestPlanMergeSameKeyOverlapIsAtomicConflict(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")

	leftDB := openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "left", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 60, `10`)}})
	left, _ := leftDB.Branch("left")
	rightDB := openDetached(t)
	mustCommit(t, rightDB, GroupRequest{RequestID: "right", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "a", 40, 100, `20`)}})
	right, _ := rightDB.Branch("right")

	plan, err := PlanBranchMerge(base, left, right)
	if err != nil {
		t.Fatal(err)
	}
	// The overlap [40,60) is the only conflict; [0,40) is left-only and
	// [60,100) is right-only and must auto-merge.
	if len(plan.Conflicts) != 1 {
		t.Fatalf("expected one atomic conflict, got %#v", plan.Conflicts)
	}
	conflict := plan.Conflicts[0]
	if conflict.Key != "a" || conflict.Valid.From != 40 || conflict.Valid.To.Value != 60 {
		t.Fatalf("conflict interval wrong: %#v", conflict)
	}
	if conflict.LeftValue.String() != `10` || conflict.RightValue.String() != `20` || conflict.ID == "" {
		t.Fatalf("conflict contenders missing: %#v", conflict)
	}
	autoLeft := autoCoverage(plan.Segments, temporal.MergeSideLeft)
	autoRight := autoCoverage(plan.Segments, temporal.MergeSideRight)
	if len(autoLeft) != 1 || autoLeft[0].From != 0 || autoLeft[0].To.Value != 40 {
		t.Fatalf("left-only auto segment wrong: %#v", autoLeft)
	}
	if len(autoRight) != 1 || autoRight[0].From != 60 || autoRight[0].To.Value != 100 {
		t.Fatalf("right-only auto segment wrong: %#v", autoRight)
	}

	// Unadjudicated merge must have zero effect.
	before := db.DurableState()
	if _, err := db.MergeBranches(MergeRequest{RequestID: "merge-blocked", RecordedAt: 40, Base: base, Left: left, Right: right}); err == nil {
		t.Fatal("merge with unresolved conflict must fail")
	}
	after := db.DurableState()
	if after.Sequence != before.Sequence || len(after.Rows) != len(before.Rows) || after.Ledger.Root() != before.Ledger.Root() {
		t.Fatal("unadjudicated merge changed durable state")
	}
	if _, ok := after.Requests["merge-blocked"]; ok {
		t.Fatal("failed merge registered a request record")
	}

	// Adjudicate the overlap in favor of the right branch.
	resolved, err := db.MergeBranches(MergeRequest{
		RequestID: "merge-done", RecordedAt: 40, Base: base, Left: left, Right: right,
		Resolutions: []MergeResolution{{ConflictID: conflict.ID, Side: temporal.MergeSideRight}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resolved.Plan.Conflicts) != 0 {
		t.Fatalf("resolved merge still lists conflicts: %#v", resolved.Plan.Conflicts)
	}
	// The winning segment keeps right-branch provenance.
	for _, segment := range resolved.Segments {
		if segment.Valid.From == 40 && segment.Valid.To.Value == 60 {
			if segment.Side != temporal.MergeSideRight || segment.Branch != "right" {
				t.Fatalf("adjudicated segment provenance wrong: %#v", segment)
			}
		}
	}
	if got := currentValue(t, db, "a", 10); got != `10` {
		t.Fatalf("a@10 expected left value 10, got %s", got)
	}
	if got := currentValue(t, db, "a", 50); got != `20` {
		t.Fatalf("a@50 expected adjudicated right value 20, got %s", got)
	}
	if got := currentValue(t, db, "a", 80); got != `20` {
		t.Fatalf("a@80 expected right value 20, got %s", got)
	}
	// Every new current row carries the branch it came from.
	for _, row := range db.DurableState().Rows {
		if row.Current() && row.Key == "a" && row.Sequence == resolved.Result.Sequence {
			if row.BranchSource == nil || row.BranchSource.Name == "" {
				t.Fatalf("merged row lost branch provenance: %#v", row)
			}
		}
	}
	if report := db.Validate(); !report.Healthy {
		t.Fatalf("post-merge validation failed: %#v", report.Problems)
	}
}

func TestMergeRejectsUnknownResolutionAndUnknownConflict(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 60, `10`)}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "a", 40, 100, `20`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	before := db.DurableState()
	if _, err := db.MergeBranches(MergeRequest{
		RequestID: "bad", RecordedAt: 40, Base: base, Left: left, Right: right,
		Resolutions: []MergeResolution{{ConflictID: "does-not-exist", Side: temporal.MergeSideLeft}},
	}); err == nil {
		t.Fatal("unknown conflict id was accepted")
	}
	after := db.DurableState()
	if after.Sequence != before.Sequence {
		t.Fatal("rejected resolution advanced the sequence")
	}
}

func TestMergeIdenticalOverlappingChangeConverges(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 60, `99`)}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 60, `99`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	plan, err := PlanBranchMerge(base, left, right)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Conflicts) != 0 {
		t.Fatalf("identical edits should converge, got conflicts %#v", plan.Conflicts)
	}
	result, err := db.MergeBranches(MergeRequest{RequestID: "conv", RecordedAt: 40, Base: base, Left: left, Right: right})
	if err != nil {
		t.Fatal(err)
	}
	if got := currentValue(t, db, "a", 30); got != `99` {
		t.Fatalf("converged value missing: %s", got)
	}
	var sawBoth bool
	for _, segment := range result.Segments {
		if segment.Side == temporal.MergeSideBoth {
			sawBoth = true
		}
	}
	if !sawBoth {
		t.Fatal("identical change was not marked as coming from both branches")
	}
}

func TestMergeIsIdempotentAndReplayDoesNotRecommit(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 50, `10`)}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "b", 0, 50, `20`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	request := MergeRequest{RequestID: "idem", RecordedAt: 40, Base: base, Left: left, Right: right}
	first, err := db.MergeBranches(request)
	if err != nil {
		t.Fatal(err)
	}
	second, err := db.MergeBranches(request)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Result.Replayed || second.Result.Transaction != first.Result.Transaction {
		t.Fatalf("replay changed identity: %#v %#v", first.Result, second.Result)
	}
	if db.state.Sequence != first.Result.Sequence || len(db.state.Ledger.Receipts) != int(first.Result.Sequence) {
		t.Fatal("replay produced a second commit")
	}
	if len(second.Segments) != len(first.Segments) {
		t.Fatal("replay lost per-segment provenance")
	}
	for idx := range first.Segments {
		a, b := first.Segments[idx], second.Segments[idx]
		if a.Key != b.Key || a.Valid != b.Valid || a.Side != b.Side || a.Branch != b.Branch || !a.Fact.equal(b.Fact) {
			t.Fatalf("replayed segment %d diverged: %#v vs %#v", idx, a, b)
		}
	}

	// Same request id with different input is rejected.
	request.RecordedAt = 41
	if _, err := db.MergeBranches(request); err == nil {
		t.Fatal("request id reuse with new input must fail")
	}
}

func TestMergeRecoveryAfterInterruption(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 50, `10`)}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "b", 0, 50, `20`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	request := MergeRequest{RequestID: "prep", RecordedAt: 40, Base: base, Left: left, Right: right, Fault: FaultAfterPrepare}
	if _, err := db.MergeBranches(request); err == nil {
		t.Fatal("expected injected prepare interruption")
	}
	reopened, err := Open(db.dir)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != db.state.Sequence {
		t.Fatal("prepare-only merge frame became visible")
	}
	// The prepare frame is discarded on reopen, so the clean retrial commits.
	request.Fault = FaultNone
	first, err := reopened.MergeBranches(request)
	if err != nil {
		t.Fatal(err)
	}
	// A post-commit crash loses nothing: reopening recovers the committed
	// frame, and replaying returns the stored merge outcome.
	if err := reopened.Reload(); err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != first.Result.Sequence {
		t.Fatalf("committed merge not recovered: %d vs %d", reopened.state.Sequence, first.Result.Sequence)
	}
	if got := currentValue(t, reopened, "a", 10); got != `10` {
		t.Fatalf("recovered merge missing left change: %s", got)
	}
	replay, err := reopened.MergeBranches(request)
	if err != nil || !replay.Result.Replayed {
		t.Fatalf("post-recovery replay failed: %#v %v", replay, err)
	}
	if replay.Result.Transaction != first.Result.Transaction {
		t.Fatal("replay changed transaction identity")
	}
}

func TestMergeRecoveryAfterCommitMarker(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 50, `10`)}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "b", 0, 50, `20`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	request := MergeRequest{RequestID: "commit-marker", RecordedAt: 40, Base: base, Left: left, Right: right, Fault: FaultAfterCommitMarker}
	if _, err := db.MergeBranches(request); err == nil {
		t.Fatal("expected injected post-commit interruption")
	}
	reopened, err := Open(db.dir)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 3 {
		t.Fatalf("committed marker frame was not recovered: seq=%d", reopened.state.Sequence)
	}
	if got := currentValue(t, reopened, "a", 10); got != `10` {
		t.Fatalf("recovered merge missing left change: %s", got)
	}
	request.Fault = FaultNone
	replay, err := reopened.MergeBranches(request)
	if err != nil || !replay.Result.Replayed {
		t.Fatalf("replay after marker recovery failed: %#v %v", replay, err)
	}
}

func TestMergePublishesOneReceiptWithOneRecordTime(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{
		mergeCorrection(t, "a", 0, 50, `10`), mergeCorrection(t, "c", 0, 10, `30`),
	}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{
		mergeCorrection(t, "b", 0, 50, `20`), mergeCorrection(t, "d", 0, 10, `40`),
	}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	result, err := db.MergeBranches(MergeRequest{RequestID: "multi", RecordedAt: 40, Base: base, Left: left, Right: right})
	if err != nil {
		t.Fatal(err)
	}
	receipt, ok := db.state.Ledger.ReceiptAt(result.Result.Sequence)
	if !ok {
		t.Fatal("merge receipt missing")
	}
	if receipt.RecordedAt != 40 {
		t.Fatalf("receipt record time %d", receipt.RecordedAt)
	}
	keys := map[string]struct{}{}
	for _, change := range receipt.Changes {
		if change.Reason == "" {
			t.Fatal("merge change lacks reason")
		}
		keys[change.Key] = struct{}{}
	}
	if len(keys) != 4 {
		t.Fatalf("expected one receipt covering four keys, got %#v", keys)
	}
	for _, row := range db.state.Rows {
		if row.Sequence == result.Result.Sequence && row.Recorded.From != 40 {
			t.Fatalf("merge row has record time %d, want 40", row.Recorded.From)
		}
	}
}

func TestMergeRefusesStaleBaseWithZeroEffect(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	// Trunk keeps moving after the base snapshot was taken.
	if _, err := db.Commit(GroupRequest{RequestID: "trunk-move", RecordedAt: 25, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 20, `777`)}}); err != nil {
		t.Fatal(err)
	}
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 50, `10`)}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "b", 0, 50, `20`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	before := db.DurableState()
	if _, err := db.MergeBranches(MergeRequest{RequestID: "stale", RecordedAt: 40, Base: base, Left: left, Right: right}); err == nil {
		t.Fatal("stale-base merge must be refused")
	}
	after := db.DurableState()
	if after.Sequence != before.Sequence || after.Ledger.Root() != before.Ledger.Root() {
		t.Fatal("refused stale merge changed state")
	}
}

func TestMergeHandlesInfiniteIntervalsAndTombstones(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{mergeInfiniteCorrection(t, "a", 0, `1`)}}); err != nil {
		t.Fatal(err)
	}
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 50, `10`)}})
	tomb, err := write.NewCorrection("a", 50, temporal.Infinity(), json.RawMessage(`null`), "test")
	if err != nil {
		t.Fatal(err)
	}
	tomb.Tombstone = true
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{tomb}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	plan, err := PlanBranchMerge(base, left, right)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Conflicts) != 0 {
		t.Fatalf("disjoint infinite/finite edits conflicted: %#v", plan.Conflicts)
	}
	result, err := db.MergeBranches(MergeRequest{RequestID: "inf", RecordedAt: 40, Base: base, Left: left, Right: right})
	if err != nil {
		t.Fatal(err)
	}
	alive, err := query.Point(db.Snapshot(), "a", 10, int64(41))
	if err != nil || !alive.Found || alive.Row.Value.String() != `10` {
		t.Fatalf("finite segment wrong: %#v %v", alive, err)
	}
	dead, err := query.Point(db.Snapshot(), "a", 100, int64(41))
	if err != nil || !dead.Deleted {
		t.Fatalf("infinite tombstone segment wrong: %#v %v", dead, err)
	}
	if report := db.Validate(); !report.Healthy {
		t.Fatalf("infinite merge invalid: %#v", report.Problems)
	}
	// The infinite tail segment must itself carry right-branch provenance.
	for _, segment := range result.Segments {
		if segment.Valid.To.Infinite && segment.Side != temporal.MergeSideRight {
			t.Fatalf("infinite tail provenance wrong: %#v", segment)
		}
	}
}

func TestMergeNoChangesWhenBranchesEqualBase(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	left, _ := db.Branch("left")
	right, _ := db.Branch("right")
	result, err := db.MergeBranches(MergeRequest{RequestID: "empty", RecordedAt: 40, Base: base, Left: left, Right: right})
	if err != nil {
		t.Fatal(err)
	}
	if !result.NoChanges || len(result.Segments) != 0 {
		t.Fatalf("expected no-change merge, got %#v", result)
	}
	if !db.state.Ledger.Receipts[len(db.state.Ledger.Receipts)-1].Noop {
		t.Fatal("empty merge receipt was not marked noop")
	}
	// Replay still returns the same receipt without a second commit.
	replay, err := db.MergeBranches(MergeRequest{RequestID: "empty", RecordedAt: 40, Base: base, Left: left, Right: right})
	if err != nil || !replay.Result.Replayed || replay.Result.Transaction != result.Result.Transaction {
		t.Fatalf("noop replay wrong: %#v %v", replay, err)
	}
}

func TestDetectBranchConflictsReportsOnlyAtomicOverlap(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 60, `10`)}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "a", 40, 100, `20`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	conflicts, err := DetectBranchConflicts(base, left, right)
	if err != nil {
		t.Fatal(err)
	}
	if len(conflicts) != 1 || conflicts[0].Valid.From != 40 || conflicts[0].Valid.To.Value != 60 {
		t.Fatalf("legacy conflict report wrong: %#v", conflicts)
	}
}

func TestMergeRowsVerifyAgainstAuditLedger(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 50, `10`)}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "b", 0, 50, `20`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")
	result, err := db.MergeBranches(MergeRequest{RequestID: "verify", RecordedAt: 40, Base: base, Left: left, Right: right})
	if err != nil {
		t.Fatal(err)
	}
	// A proof for every created row must verify against the final ledger.
	state := db.DurableState()
	for _, change := range result.Result.Changes {
		for _, id := range change.Created {
			proof, err := audit.ProveRow(state.Rows, &state.Ledger, id)
			if err != nil {
				t.Fatalf("proof for %s: %v", id, err)
			}
			if err := audit.VerifyRowProof(proof, state.Rows); err != nil {
				t.Fatalf("proof verification for %s: %v", id, err)
			}
		}
	}
}

func TestMergeTombstoneAgainstValueConflict(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 100, `1`)}}); err != nil {
		t.Fatal(err)
	}
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	tomb := mergeCorrection(t, "a", 0, 100, `null`)
	tomb.Tombstone = true
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{tomb}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 100, `42`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	plan, err := PlanBranchMerge(base, left, right)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Conflicts) != 1 || !plan.Conflicts[0].LeftTomb || plan.Conflicts[0].RightTomb {
		t.Fatalf("tombstone/value conflict classified wrong: %#v", plan.Conflicts)
	}
	// Choose the tombstone side.
	result, err := db.MergeBranches(MergeRequest{
		RequestID: "tomb", RecordedAt: 40, Base: base, Left: left, Right: right,
		Resolutions: []MergeResolution{{ConflictID: plan.Conflicts[0].ID, Side: temporal.MergeSideLeft}},
	})
	if err != nil {
		t.Fatal(err)
	}
	point, err := query.Point(db.Snapshot(), "a", 50, 41)
	if err != nil || point.Found || !point.Deleted {
		t.Fatalf("adjudicated tombstone not visible: %#v %v", point, err)
	}
	for _, segment := range result.Segments {
		if !segment.Fact.Tombstone {
			t.Fatalf("winning segment lost tombstone fact: %#v", segment)
		}
	}
	if report := db.Validate(); !report.Healthy {
		t.Fatalf("tombstone merge invalid: %#v", report.Problems)
	}
}

func TestMergeIdenticalTombstoneConverges(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 100, `1`)}}); err != nil {
		t.Fatal(err)
	}
	base, _ := db.Branch("base")
	makeTomb := func() write.Correction {
		c := mergeCorrection(t, "a", 0, 100, `null`)
		c.Tombstone = true
		return c
	}
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{makeTomb()}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{makeTomb()}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	plan, err := PlanBranchMerge(base, left, right)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Conflicts) != 0 {
		t.Fatalf("identical tombstones should converge: %#v", plan.Conflicts)
	}
	if _, err := db.MergeBranches(MergeRequest{RequestID: "conv-tomb", RecordedAt: 40, Base: base, Left: left, Right: right}); err != nil {
		t.Fatal(err)
	}
	point, err := query.Point(db.Snapshot(), "a", 50, 41)
	if err != nil || !point.Deleted {
		t.Fatalf("converged tombstone missing: %#v %v", point, err)
	}
}

func TestMergeCarriesAttributesAndProvenancePerSegment(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 100, `1`)}}); err != nil {
		t.Fatal(err)
	}
	base, _ := db.Branch("base")
	leftAttr := map[string]string{"origin": "left"}
	rightAttr := map[string]string{"origin": "right"}
	leftCorrection := mergeCorrection(t, "a", 0, 50, `10`)
	leftCorrection.Attributes = leftAttr
	rightCorrection := mergeCorrection(t, "a", 50, 100, `20`)
	rightCorrection.Attributes = rightAttr
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{leftCorrection}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{rightCorrection}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	result, err := db.MergeBranches(MergeRequest{RequestID: "attr", RecordedAt: 40, Base: base, Left: left, Right: right})
	if err != nil {
		t.Fatal(err)
	}
	byFrom := map[int64]temporal.Row{}
	for _, row := range db.DurableState().Rows {
		if row.Current() && row.Sequence == result.Result.Sequence {
			byFrom[row.Valid.From] = row
		}
	}
	leftRow, ok := byFrom[0]
	if !ok || leftRow.Attributes["origin"] != "left" || leftRow.BranchSource == nil || leftRow.BranchSource.Side != temporal.MergeSideLeft {
		t.Fatalf("left segment provenance/attributes wrong: %#v", byFrom)
	}
	rightRow, ok := byFrom[50]
	if !ok || rightRow.Attributes["origin"] != "right" || rightRow.BranchSource == nil || rightRow.BranchSource.Side != temporal.MergeSideRight {
		t.Fatalf("right segment provenance/attributes wrong: %#v", byFrom)
	}
	// Adjacent segments must not have been coalesced, or origin would be lost.
	if len(byFrom) != 2 {
		t.Fatalf("expected two separately-sourced segments, got %d", len(byFrom))
	}
}

func TestMergeNewKeyFromOneBranch(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 100, `1`)}}); err != nil {
		t.Fatal(err)
	}
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	// Left adds a brand-new key that exists on neither base nor right.
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "new", 0, 50, `99`)}})
	// Right edits the existing key.
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 50, `2`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	plan, err := PlanBranchMerge(base, left, right)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Conflicts) != 0 {
		t.Fatalf("new-key merge conflicted: %#v", plan.Conflicts)
	}
	result, err := db.MergeBranches(MergeRequest{RequestID: "newkey", RecordedAt: 40, Base: base, Left: left, Right: right})
	if err != nil {
		t.Fatal(err)
	}
	if got := currentValue(t, db, "new", 10); got != `99` {
		t.Fatalf("new key missing: %s", got)
	}
	if got := currentValue(t, db, "a", 10); got != `2` {
		t.Fatalf("right edit missing: %s", got)
	}
	// The brand-new segment has no base parent and that must pass lineage.
	for _, row := range db.DurableState().Rows {
		if row.Key == "new" && row.Current() && len(row.Parents) != 0 {
			t.Fatalf("parentless new-key segment gained a parent: %#v", row)
		}
	}
	if report := db.Validate(); !report.Healthy {
		t.Fatalf("new-key merge invalid: %#v", report.Problems)
	}
	_ = result
}

func TestMergePartialOverlapSplitsAtomicSegments(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 100, `1`)}}); err != nil {
		t.Fatal(err)
	}
	base, _ := db.Branch("base")
	// Left edits [20,80), right edits [60,100): conflict only on [60,80).
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 20, 80, `10`)}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "a", 60, 100, `20`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")

	plan, err := PlanBranchMerge(base, left, right)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Conflicts) != 1 {
		t.Fatalf("expected one conflict, got %#v", plan.Conflicts)
	}
	if c := plan.Conflicts[0]; c.Valid.From != 60 || c.Valid.To.Value != 80 {
		t.Fatalf("conflict should be [60,80), got %v", c.Valid)
	}
	// Auto segments: [20,60) left, [80,100) right. Base keeps [0,20).
	auto := map[string]temporal.MergeSide{}
	for _, segment := range plan.Segments {
		auto[segment.Valid.String()] = segment.Side
	}
	if auto["[20,60)"] != temporal.MergeSideLeft || auto["[80,100)"] != temporal.MergeSideRight {
		t.Fatalf("auto segmentation wrong: %#v", auto)
	}
	result, err := db.MergeBranches(MergeRequest{
		RequestID: "partial", RecordedAt: 40, Base: base, Left: left, Right: right,
		Resolutions: []MergeResolution{{ConflictID: plan.Conflicts[0].ID, Side: temporal.MergeSideLeft}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// [0,20) stays base=1, [20,80) left=10 (winner over overlap), [80,100) right=20.
	cases := map[int64]string{5: `1`, 30: `10`, 70: `10`, 90: `20`}
	for validAt, want := range cases {
		if got := currentValue(t, db, "a", validAt); got != want {
			t.Fatalf("a@%d = %s, want %s", validAt, got, want)
		}
	}
	if report := db.Validate(); !report.Healthy {
		t.Fatalf("partial merge invalid: %#v %#v", report.Problems, result)
	}
}

func TestMergeValidationRejectsBadInput(t *testing.T) {
	db := seedBranchWorld(t)
	base, _ := db.Branch("base")
	leftDB, rightDB := openDetached(t), openDetached(t)
	mustCommit(t, leftDB, GroupRequest{RequestID: "l", RecordedAt: 30, Corrections: []write.Correction{mergeCorrection(t, "a", 0, 60, `10`)}})
	mustCommit(t, rightDB, GroupRequest{RequestID: "r", RecordedAt: 31, Corrections: []write.Correction{mergeCorrection(t, "a", 40, 100, `20`)}})
	left, _ := leftDB.Branch("left")
	right, _ := rightDB.Branch("right")
	plan, err := PlanBranchMerge(base, left, right)
	if err != nil {
		t.Fatal(err)
	}
	cid := plan.Conflicts[0].ID

	// Missing request identity and record time.
	if _, err := db.MergeBranches(MergeRequest{RecordedAt: 40, Base: base, Left: left, Right: right}); err == nil {
		t.Fatal("missing request_id accepted")
	}
	if _, err := db.MergeBranches(MergeRequest{RequestID: "x", Base: base, Left: left, Right: right}); err == nil {
		t.Fatal("missing recorded_at accepted")
	}
	// A branch without audit identity cannot participate.
	badBase := base
	badBase.AuditRoot = ""
	if _, err := PlanBranchMerge(badBase, left, right); err == nil {
		t.Fatal("branch without audit identity accepted")
	}
	// Resolution side must be left or right.
	if _, err := db.MergeBranches(MergeRequest{
		RequestID: "bad-side", RecordedAt: 40, Base: base, Left: left, Right: right,
		Resolutions: []MergeResolution{{ConflictID: cid, Side: temporal.MergeSideBase}},
	}); err == nil {
		t.Fatal("invalid resolution side accepted")
	}
	// Duplicate adjudication of the same conflict.
	if _, err := db.MergeBranches(MergeRequest{
		RequestID: "dup", RecordedAt: 40, Base: base, Left: left, Right: right,
		Resolutions: []MergeResolution{
			{ConflictID: cid, Side: temporal.MergeSideLeft},
			{ConflictID: cid, Side: temporal.MergeSideRight},
		},
	}); err == nil {
		t.Fatal("duplicate conflict adjudication accepted")
	}
	// Expected-sequence mismatch is rejected before any write.
	wrongSeq := uint64(999)
	before := db.DurableState().Sequence
	if _, err := db.MergeBranches(MergeRequest{
		RequestID: "seq", RecordedAt: 40, Base: base, Left: left, Right: right, ExpectedSeq: &wrongSeq,
		Resolutions: []MergeResolution{{ConflictID: cid, Side: temporal.MergeSideLeft}},
	}); err == nil {
		t.Fatal("expected_sequence mismatch accepted")
	}
	if db.DurableState().Sequence != before {
		t.Fatal("validation failure advanced the sequence")
	}
	// Record time must follow the last commit.
	if _, err := db.MergeBranches(MergeRequest{
		RequestID: "oldtime", RecordedAt: 5, Base: base, Left: left, Right: right,
		Resolutions: []MergeResolution{{ConflictID: cid, Side: temporal.MergeSideLeft}},
	}); err == nil {
		t.Fatal("non-increasing recorded_at accepted")
	}
}

func openDetached(t *testing.T) *Database {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "branch"))
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func mustCommit(t *testing.T, db *Database, request GroupRequest) {
	t.Helper()
	if _, err := db.Commit(request); err != nil {
		t.Fatalf("commit %s: %v", request.RequestID, err)
	}
}

func autoCoverage(segments []MergeSegment, side temporal.MergeSide) []temporal.Interval {
	var out []temporal.Interval
	for _, segment := range segments {
		if segment.Side == side && segment.ConflictID == "" {
			out = append(out, segment.Valid)
		}
	}
	return out
}
