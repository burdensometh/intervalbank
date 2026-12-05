package tx

import (
	"bytes"
	"encoding/json"
	"math"
	"path/filepath"
	"testing"

	"intervalbank/audit"
	"intervalbank/query"
	"intervalbank/temporal"
	"intervalbank/write"
)

func legacyFixture(t *testing.T, rows []temporal.LegacyRow) []temporal.Row {
	t.Helper()
	var encoded bytes.Buffer
	if err := temporal.EncodeLegacyV1(&encoded, rows); err != nil {
		t.Fatal(err)
	}
	decoded, err := temporal.DecodeLegacyV1(bytes.NewReader(encoded.Bytes()), "import-1", "legacy-import", 1)
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}

func twoTimeFixture(t *testing.T) []temporal.Row {
	return legacyFixture(t, []temporal.LegacyRow{
		{Key: "price/A", ValidFrom: 0, ValidThrough: 9, RecordedAt: 100, Value: json.RawMessage(`10`)},
		{Key: "price/A", ValidFrom: 10, ValidThrough: math.MaxInt64, RecordedAt: 100, Value: json.RawMessage(`12`)},
		{Key: "status/B", ValidFrom: -5, ValidThrough: 5, RecordedAt: 101, Value: json.RawMessage(`"active"`)},
	})
}

// Importing v1 facts keeps each fact's original known record time and gives a
// reader at that time a non-genesis audit root proving the visible facts.
func TestLegacyImportProvesFactsAtTheirOriginalRecordTime(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := db.InstallLegacy("import-1", twoTimeFixture(t), FaultNone)
	if err != nil {
		t.Fatal(err)
	}
	if result.Sequence != 2 || len(result.ImportedReceipts) != 2 {
		t.Fatalf("expected two import receipts, got seq=%d receipts=%d", result.Sequence, len(result.ImportedReceipts))
	}
	if result.ImportedReceipts[0].RecordedAt != 100 || result.ImportedReceipts[1].RecordedAt != 101 {
		t.Fatalf("import receipts lost original record times: %#v", result.ImportedReceipts)
	}
	if result.ImportedReceipts[1].PreviousRoot != result.ImportedReceipts[0].Root {
		t.Fatalf("import receipts are not chained together")
	}

	snapshot := db.Snapshot()
	// At recorded time 100 the price facts are visible and must be provable
	// against the first import receipt, not genesis.
	at100, err := query.Point(snapshot, "price/A", 5, 100)
	if err != nil || !at100.Found {
		t.Fatalf("legacy fact not visible at its original record time: %#v %v", at100, err)
	}
	if at100.AuditRoot == audit.GenesisRoot {
		t.Fatalf("audit root at original record time is still genesis")
	}
	if at100.AuditRoot != result.ImportedReceipts[0].Root {
		t.Fatalf("root at recorded=100 does not match the first import receipt")
	}
	if at100.Row.Recorded.From != 100 {
		t.Fatalf("row lost its original known time: %#v", at100.Row)
	}
	// Before any legacy fact was known, the root must remain genesis.
	before, err := query.Point(snapshot, "price/A", 5, 99)
	if err != nil || before.Found || before.AuditRoot != audit.GenesisRoot {
		t.Fatalf("pre-import view must be empty under genesis: %#v %v", before, err)
	}
	// The second record time extends the chain instead of replacing the root.
	at101, err := query.Point(snapshot, "status/B", 0, 101)
	if err != nil || !at101.Found || at101.AuditRoot != result.ImportedReceipts[1].Root {
		t.Fatalf("second record time not proven by its import receipt: %#v %v", at101, err)
	}

	// Every visible legacy row carries a verifiable import proof anchored to a
	// non-genesis introduction receipt.
	for _, row := range snapshot.Rows {
		proof, err := audit.ProveRow(snapshot.Rows, snapshot.Ledger, row.ID)
		if err != nil {
			t.Fatalf("legacy row %s has no import proof: %v", row.ID, err)
		}
		if proof.IntroducedBy.Root == audit.GenesisRoot || proof.Chain.FinalRoot != snapshot.Ledger.Root() {
			t.Fatalf("row %s proof is not bound to the verifiable chain", row.ID)
		}
		if err := audit.VerifyRowProof(proof, snapshot.Rows); err != nil {
			t.Fatalf("row %s proof failed verification: %v", row.ID, err)
		}
	}
	if report := ValidateDurableState(db.DurableState()); !report.Healthy {
		t.Fatalf("imported state is not consistent: %#v", report.Problems)
	}
}

// Repeating an import with the same request_id and input is a replay that adds
// no rows, receipts, or requests; different input is rejected.
func TestLegacyImportIdempotentReplay(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	rows := twoTimeFixture(t)
	first, err := db.InstallLegacy("import-1", rows, FaultNone)
	if err != nil {
		t.Fatal(err)
	}
	second, err := db.InstallLegacy("import-1", rows, FaultNone)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Replayed || second.AuditRoot != first.AuditRoot || second.Sequence != first.Sequence {
		t.Fatalf("replayed import changed the ledger: %#v %#v", first, second)
	}
	state := db.DurableState()
	if state.Sequence != 2 || len(state.Rows) != 3 || len(state.Requests) != 1 || len(state.Ledger.Receipts) != 2 {
		t.Fatalf("replay added effects: seq=%d rows=%d requests=%d receipts=%d", state.Sequence, len(state.Rows), len(state.Requests), len(state.Ledger.Receipts))
	}

	changed := legacyFixture(t, []temporal.LegacyRow{
		{Key: "price/A", ValidFrom: 0, ValidThrough: 9, RecordedAt: 100, Value: json.RawMessage(`999`)},
	})
	if _, err := db.InstallLegacy("import-1", changed, FaultNone); err == nil {
		t.Fatalf("request_id reuse with different input must fail")
	}
}

// An interruption after the prepare marker leaves no import effect; an
// interruption after the commit marker leaves the whole multi-receipt block
// durable, and reopening plus retrying adds nothing new.
func TestLegacyImportInterruptionAndReopen(t *testing.T) {
	fixture := twoTimeFixture(t)

	prepareDir := filepath.Join(t.TempDir(), "prepare")
	db, err := Open(prepareDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.InstallLegacy("import-1", fixture, FaultAfterPrepare); err == nil {
		t.Fatalf("expected injected prepare interruption")
	}
	reopened, err := Open(prepareDir)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 0 || len(reopened.state.Rows) != 0 || len(reopened.state.Ledger.Receipts) != 0 {
		t.Fatalf("prepare-only import became durable: %#v", reopened.state)
	}
	retry, err := reopened.InstallLegacy("import-1", fixture, FaultNone)
	if err != nil {
		t.Fatal(err)
	}
	if retry.Replayed || retry.Sequence != 2 {
		t.Fatalf("retry after prepare did not perform a fresh import: %#v", retry)
	}

	commitDir := filepath.Join(t.TempDir(), "commit")
	db, err = Open(commitDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.InstallLegacy("import-1", fixture, FaultAfterCommitMarker); err == nil {
		t.Fatalf("expected injected commit-marker interruption")
	}
	reopened, err = Open(commitDir)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 2 || len(reopened.state.Rows) != 3 || len(reopened.state.Ledger.Receipts) != 2 {
		t.Fatalf("committed import block did not recover intact: seq=%d rows=%d receipts=%d",
			reopened.state.Sequence, len(reopened.state.Rows), len(reopened.state.Ledger.Receipts))
	}
	replay, err := reopened.InstallLegacy("import-1", fixture, FaultNone)
	if err != nil {
		t.Fatal(err)
	}
	if !replay.Replayed || replay.AuditRoot != reopened.state.Ledger.Root() {
		t.Fatalf("retry after reopen was not an idempotent replay")
	}
	if report := ValidateDurableState(reopened.DurableState()); !report.Healthy {
		t.Fatalf("reopened import is not consistent: %#v", report.Problems)
	}
}

// All rows sharing one v1 record time are introduced by a single receipt.
func TestLegacyImportGroupsByRecordTime(t *testing.T) {
	rows := legacyFixture(t, []temporal.LegacyRow{
		{Key: "k1", ValidFrom: 0, ValidThrough: 9, RecordedAt: 50, Value: json.RawMessage(`1`)},
		{Key: "k2", ValidFrom: 0, ValidThrough: 9, RecordedAt: 50, Value: json.RawMessage(`2`)},
		{Key: "k3", ValidFrom: 0, ValidThrough: 9, RecordedAt: 70, Value: json.RawMessage(`3`)},
	})
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := db.InstallLegacy("import-1", rows, FaultNone)
	if err != nil {
		t.Fatal(err)
	}
	if result.Sequence != 2 || len(result.ImportedReceipts) != 2 {
		t.Fatalf("expected one receipt per distinct record time, got %d", len(result.ImportedReceipts))
	}
	if result.ImportedReceipts[0].RecordedAt != 50 || len(result.ImportedReceipts[0].Changes) != 2 {
		t.Fatalf("same-time rows were not grouped into one receipt: %#v", result.ImportedReceipts[0])
	}
	if result.ImportedReceipts[1].RecordedAt != 70 {
		t.Fatalf("second receipt has wrong record time: %#v", result.ImportedReceipts[1])
	}
	if report := ValidateDurableState(db.DurableState()); !report.Healthy {
		t.Fatalf("grouped import is not consistent: %#v", report.Problems)
	}
}

// Corrections after an import extend the same hash chain, close legacy rows at
// the new record time, and remain verifiable through the import receipts.
func TestCorrectionsContinueImportChain(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	importResult, err := db.InstallLegacy("import-1", twoTimeFixture(t), FaultNone)
	if err != nil {
		t.Fatal(err)
	}
	correction, err := write.NewCorrection("price/A", 0, temporal.Finite(10), json.RawMessage(`11`), "post-import-fix")
	if err != nil {
		t.Fatal(err)
	}
	fix, err := db.Commit(GroupRequest{RequestID: "fix-1", RecordedAt: 200, Corrections: []write.Correction{correction}})
	if err != nil {
		t.Fatal(err)
	}
	if fix.Sequence != 3 || fix.AuditRoot == importResult.AuditRoot {
		t.Fatalf("correction did not extend the import chain: %#v", fix)
	}
	snapshot := db.Snapshot()
	if snapshot.Ledger.Receipts[2].PreviousRoot != importResult.AuditRoot {
		t.Fatalf("correction receipt is not linked to the last import root")
	}

	// The historical view still proves the legacy fact from an import receipt
	// (the second one, which was already the ledger root at recorded time 150).
	historical, err := query.Point(snapshot, "price/A", 5, 150)
	if err != nil || !historical.Found || historical.Row.Value.String() != `10` {
		t.Fatalf("legacy view changed: %#v %v", historical, err)
	}
	if historical.AuditRoot != importResult.ImportedReceipts[1].Root || historical.AuditRoot == audit.GenesisRoot {
		t.Fatalf("historical root no longer points at an import receipt: %s", historical.AuditRoot)
	}
	// Right at the fact's original known time the introducing receipt is the root.
	atOrigin, err := query.Point(snapshot, "price/A", 5, 100)
	if err != nil || atOrigin.AuditRoot != importResult.ImportedReceipts[0].Root {
		t.Fatalf("root at the original record time is not the introducing receipt: %#v %v", atOrigin, err)
	}
	current, err := query.Point(snapshot, "price/A", 5, 250)
	if err != nil || !current.Found || current.Row.Value.String() != `11` {
		t.Fatalf("correction not visible: %#v %v", current, err)
	}
	if current.AuditRoot != fix.AuditRoot {
		t.Fatalf("current view is not proven by the correction receipt")
	}
	// The new row's lineage reaches back to the legacy row it replaced.
	proof, err := audit.ProveRow(snapshot.Rows, snapshot.Ledger, current.Row.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(proof.Ancestors) == 0 {
		t.Fatalf("correction row lost its legacy parent lineage")
	}
	if err := audit.VerifyRowProof(proof, snapshot.Rows); err != nil {
		t.Fatalf("correction row does not verify against the import chain: %v", err)
	}
	if report := ValidateDurableState(db.DurableState()); !report.Healthy {
		t.Fatalf("post-import state is not consistent: %#v", report.Problems)
	}
}
