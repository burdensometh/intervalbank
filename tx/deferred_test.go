package tx

import (
	"path/filepath"
	"testing"

	"intervalbank/query"
	"intervalbank/temporal"
	"intervalbank/write"
)

func deferredCorrection(t *testing.T, key string, from, to int64, value string) write.Correction {
	t.Helper()
	c, err := write.NewCorrection(key, from, temporal.Finite(to), jsonRaw(value), "deferred")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func jsonRaw(text string) (raw []byte) {
	return []byte(text)
}

func seedDeferredDB(t *testing.T) *Database {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{
		RequestID: "seed", RecordedAt: 100,
		Corrections: []write.Correction{testCorrection(t, "p", 0, 100, `10`)},
	}); err != nil {
		t.Fatal(err)
	}
	return db
}

// A registered group is not a published fact before maturity: queries keep
// returning the old value, no ledger/audit movement happens, and processing
// before the maturity instant is a no-op.
func TestDeferredHiddenUntilMaturity(t *testing.T) {
	db := seedDeferredDB(t)
	rootBefore := db.state.Ledger.Root()
	receipt, err := db.RegisterDeferred(DeferredRequest{
		RequestID: "d1", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{deferredCorrection(t, "p", 10, 20, `5`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Status != DeferredPending {
		t.Fatalf("new group status = %q", receipt.Status)
	}
	if db.state.Sequence != 1 || db.state.Ledger.Root() != rootBefore {
		t.Fatalf("registration moved the audit ledger")
	}
	// The deferred value is invisible through the normal indexed read path.
	res, err := query.Point(db.Snapshot(), "p", 15, 250)
	if err != nil || res.Row.Value.String() != `10` {
		t.Fatalf("pending correction leaked into query: %#v %v", res, err)
	}
	// A scheduler pass before maturity considers nothing.
	report, err := db.ProcessDue(250)
	if err != nil || report.Considered != 0 {
		t.Fatalf("early processing was not a no-op: %#v %v", report, err)
	}
	res, _ = query.Point(db.Snapshot(), "p", 15, 250)
	if res.Row.Value.String() != `10` {
		t.Fatalf("value changed before maturity")
	}
}

// At maturity the group becomes visible exactly at the publication time while
// the original application time remains recorded on the group.
func TestDeferredActivatesAtMaturityAndKeepsApplicationTime(t *testing.T) {
	db := seedDeferredDB(t)
	if _, err := db.RegisterDeferred(DeferredRequest{
		RequestID: "d1", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{deferredCorrection(t, "p", 10, 20, `5`)},
	}); err != nil {
		t.Fatal(err)
	}
	report, err := db.ProcessDue(300)
	if err != nil || report.Activated != 1 {
		t.Fatalf("activation failed: %#v %v", report, err)
	}
	publishedAt := report.Results[0].RecordedAt
	// Just before publication the old value is still seen.
	before, _ := query.Point(db.Snapshot(), "p", 15, publishedAt-1)
	if before.Row.Value.String() != `10` {
		t.Fatalf("value visible before publication: %#v", before)
	}
	// At and after publication the corrected value is seen.
	after, _ := query.Point(db.Snapshot(), "p", 15, publishedAt)
	if after.Row.Value.String() != `5` {
		t.Fatalf("corrected value not published: %#v", after)
	}
	status, err := db.DeferredStatus("d1")
	if err != nil {
		t.Fatal(err)
	}
	if status.AppliedAt != 120 || status.MaturesAt != 300 || status.Status != DeferredActive {
		t.Fatalf("application time or status wrong: %#v", status)
	}
	if status.ActivatedSeq != db.state.Sequence {
		t.Fatalf("activation sequence not linked")
	}
}

// A group whose observed old row changes inside its range before maturity is
// parked as blocked, performs no write, and can be deliberately activated or
// cancelled afterwards.
func TestDeferredBlocksWhenOldRowNoLongerMatches(t *testing.T) {
	db := seedDeferredDB(t)
	if _, err := db.RegisterDeferred(DeferredRequest{
		RequestID: "d1", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{deferredCorrection(t, "p", 10, 20, `5`)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{
		RequestID: "interim", RecordedAt: 200,
		Corrections: []write.Correction{testCorrection(t, "p", 12, 16, `99`)},
	}); err != nil {
		t.Fatal(err)
	}
	seqBefore := db.state.Sequence
	report, err := db.ProcessDue(300)
	if err != nil || report.Blocked != 1 || report.Activated != 0 {
		t.Fatalf("expected block: %#v %v", report, err)
	}
	if db.state.Sequence != seqBefore {
		t.Fatalf("blocked group performed a write")
	}
	status, _ := db.DeferredStatus("d1")
	if status.Status != DeferredBlocked || status.BlockReason == "" {
		t.Fatalf("group not parked with reason: %#v", status)
	}
	// Manual activation deliberately resolves the blocked group.
	receipt, err := db.ActivateDeferred("d1", 301)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Status != DeferredActive || receipt.RecordedAt != 301 {
		t.Fatalf("manual activation wrong: %#v", receipt)
	}
}

// Cancel and activate are mutually exclusive terminal outcomes.
func TestDeferredCancelAndActivateAreExclusive(t *testing.T) {
	db := seedDeferredDB(t)
	if _, err := db.RegisterDeferred(DeferredRequest{
		RequestID: "d1", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{deferredCorrection(t, "p", 10, 20, `5`)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CancelDeferred("d1", 150); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CancelDeferred("d1", 160); err == nil {
		t.Fatalf("second cancel must fail")
	}
	if _, err := db.ActivateDeferred("d1", 300); err == nil {
		t.Fatalf("cancelled group must not activate")
	}
	if _, err := db.ProcessDue(300); err != nil || db.state.Sequence != 1 {
		t.Fatalf("cancelled group was processed")
	}
	status, _ := db.DeferredStatus("d1")
	if status.Status != DeferredCancelled {
		t.Fatalf("status = %q", status.Status)
	}
}

// Repeated scheduler passes and reopen never produce more than one write.
func TestDeferredSchedulingIsIdempotentAcrossReopen(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	db, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 100, Corrections: []write.Correction{testCorrection(t, "p", 0, 100, `10`)}})
	if _, err := db.RegisterDeferred(DeferredRequest{
		RequestID: "d1", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{deferredCorrection(t, "p", 10, 20, `5`)},
	}); err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 3; pass++ {
		if _, err := db.ProcessDue(300); err != nil {
			t.Fatal(err)
		}
	}
	if db.state.Sequence != 2 {
		t.Fatalf("expected exactly one activation write, got sequence %d", db.state.Sequence)
	}
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.ProcessDue(400); err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 2 {
		t.Fatalf("reopen produced a duplicate write: %d", reopened.state.Sequence)
	}
	group := reopened.state.Deferred[reopened.findID(t, "d1")]
	if group.Status != DeferredActive {
		t.Fatalf("status after reopen = %q", group.Status)
	}
}

// Registry frames interleaved around a checkpoint are fully recovered,
// including same-sequence frames that arrive after the checkpoint is written.
func TestDeferredRegistrySurvivesCheckpointAndReopen(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	db, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 100, Corrections: []write.Correction{testCorrection(t, "p", 0, 100, `10`)}})
	if _, err := db.RegisterDeferred(DeferredRequest{
		RequestID: "d1", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{deferredCorrection(t, "p", 10, 20, `5`)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RegisterDeferred(DeferredRequest{
		RequestID: "d2", AppliedAt: 130, MaturesAt: 400,
		Corrections: []write.Correction{deferredCorrection(t, "p", 40, 50, `7`)},
	}); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(reopened.state.Deferred) != 2 {
		t.Fatalf("lost registry frames across checkpoint: %d", len(reopened.state.Deferred))
	}
	report, err := reopened.ProcessDue(400)
	if err != nil {
		t.Fatal(err)
	}
	if report.Considered != 2 || report.Activated != 2 {
		t.Fatalf("both groups should activate after reopen: %#v", report)
	}
	if report := ValidateDurableState(reopened.state.Clone()); !report.Healthy {
		t.Fatalf("state invalid after recovery: %#v", report.Problems)
	}
}

// Re-registering the same request id with identical input is idempotent;
// changed input is rejected.
func TestDeferredRegistrationIdempotency(t *testing.T) {
	db := seedDeferredDB(t)
	req := DeferredRequest{RequestID: "d1", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{deferredCorrection(t, "p", 10, 20, `5`)}}
	first, err := db.RegisterDeferred(req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := db.RegisterDeferred(req)
	if err != nil || !second.Replayed || second.GroupID != first.GroupID {
		t.Fatalf("replay not idempotent: %#v %v", second, err)
	}
	changed := req
	changed.MaturesAt = 350
	if _, err := db.RegisterDeferred(changed); err == nil {
		t.Fatalf("changed input under same request id must fail")
	}
}

// A narrow value change nested inside the correction interval must block even
// when it avoids sampled endpoints, while an unrelated split that keeps the
// observed value must still activate.
func TestDeferredDetectsNestedDriftAndToleratesBenignSplit(t *testing.T) {
	// Nested drift: a different value lands inside the deferred interval.
	db := seedDeferredDB(t)
	if _, err := db.RegisterDeferred(DeferredRequest{
		RequestID: "nested", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{deferredCorrection(t, "p", 50, 60, `99`)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{
		RequestID: "drift", RecordedAt: 200,
		Corrections: []write.Correction{testCorrection(t, "p", 52, 55, `777`)},
	}); err != nil {
		t.Fatal(err)
	}
	report, err := db.ProcessDue(300)
	if err != nil || report.Blocked != 1 {
		t.Fatalf("nested drift must block: %#v %v", report, err)
	}

	// Benign split: a correction elsewhere splits rows but the observed value 10
	// still covers the whole deferred interval, so activation proceeds.
	db2 := seedDeferredDB(t)
	if _, err := db2.RegisterDeferred(DeferredRequest{
		RequestID: "benign", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{deferredCorrection(t, "p", 10, 20, `5`)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.Commit(GroupRequest{
		RequestID: "elsewhere", RecordedAt: 200,
		Corrections: []write.Correction{testCorrection(t, "p", 60, 70, `10`)},
	}); err != nil {
		t.Fatal(err)
	}
	report2, err := db2.ProcessDue(300)
	if err != nil || report2.Activated != 1 {
		t.Fatalf("benign split should still activate: %#v %v", report2, err)
	}
}

// A deferred group must replace at least one existing current row. Registering
// against an empty key, or a group where one key has no matching current row,
// is rejected before anything is durably stored.
func TestDeferredRequiresExistingCurrentRow(t *testing.T) {
	empty, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := empty.RegisterDeferred(DeferredRequest{
		RequestID: "d", AppliedAt: 10, MaturesAt: 20,
		Corrections: []write.Correction{deferredCorrection(t, "p", 0, 10, `5`)},
	}); err == nil {
		t.Fatalf("registration against an empty database must fail")
	}
	if len(empty.state.Deferred) != 0 {
		t.Fatalf("rejected registration left durable state")
	}

	db := seedDeferredDB(t)
	partial := DeferredRequest{
		RequestID: "partial", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{
			deferredCorrection(t, "p", 10, 20, `5`),
			deferredCorrection(t, "missing-key", 0, 10, `6`),
		},
	}
	if _, err := db.RegisterDeferred(partial); err == nil {
		t.Fatalf("group with an unmatched key must fail")
	}
}

func (db *Database) findID(t *testing.T, requestID string) string {
	t.Helper()
	group := findDeferredByRequest(db.state.Deferred, requestID)
	if group == nil {
		t.Fatalf("group %s missing", requestID)
	}
	return group.ID
}

// A prepare-only interruption during deferred activation is discarded on
// reopen; a post-commit-marker interruption is recovered, and the subsequent
// scheduler pass never creates a second write.
func TestDeferredActivationFaultRecovery(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	db, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	db.Commit(GroupRequest{RequestID: "seed", RecordedAt: 100, Corrections: []write.Correction{testCorrection(t, "p", 0, 100, `10`)}})
	if _, err := db.RegisterDeferred(DeferredRequest{
		RequestID: "prep", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{deferredCorrection(t, "p", 10, 20, `5`)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ProcessDueWithFault(300, FaultAfterPrepare); err == nil {
		t.Fatalf("expected injected prepare interruption")
	}
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 1 {
		t.Fatalf("prepare-only deferred frame became visible: seq %d", reopened.state.Sequence)
	}
	group := findDeferredByRequest(reopened.state.Deferred, "prep")
	if group == nil || group.Status != DeferredPending {
		t.Fatalf("group should remain pending after discarded prepare: %#v", group)
	}
	if _, err := reopened.ProcessDueWithFault(300, FaultAfterCommitMarker); err == nil {
		t.Fatalf("expected injected post-commit interruption")
	}
	reopened, err = Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 2 {
		t.Fatalf("committed activation was not recovered: seq %d", reopened.state.Sequence)
	}
	res, err := query.Point(reopened.Snapshot(), "p", 15, 300)
	if err != nil || res.Row.Value.String() != `5` {
		t.Fatalf("recovered deferred value wrong: %#v %v", res, err)
	}
	// A further pass must not write the activation again.
	if _, err := reopened.ProcessDue(400); err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 2 {
		t.Fatalf("scheduler created a duplicate write")
	}
}
