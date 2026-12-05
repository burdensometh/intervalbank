package audit

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"intervalbank/temporal"
)

func mustTestValue(text string) temporal.Value {
	value, err := temporal.NewValue(json.RawMessage(text))
	if err != nil {
		panic(err)
	}
	return value
}

func fixtureRow(id, key string, validFrom int64, validTo temporal.Bound, recFrom int64, recTo temporal.Bound, sequence uint64, requestID string, tombstone bool, value string) temporal.Row {
	return temporal.Row{
		ID: id, Key: key,
		Valid:    temporal.MustInterval(validFrom, validTo),
		Recorded: temporal.MustInterval(recFrom, recTo),
		Value:    mustTestValue(value), Tombstone: tombstone, Sequence: sequence,
		Transaction: "tx-" + requestID, RequestID: requestID,
	}
}

func appendFixtureReceipt(t *testing.T, ledger *Ledger, sequence uint64, recordedAt int64, requestID string, changes []Change) Receipt {
	t.Helper()
	receipt, err := BuildReceipt(ledger.Root(), sequence, "tx-"+requestID, requestID, "digest-"+requestID, recordedAt, changes, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Append(receipt); err != nil {
		t.Fatal(err)
	}
	return receipt
}

func resealForTest(t *testing.T, proof AbsenceProof) AbsenceProof {
	t.Helper()
	digest, err := sealAbsenceProof(proof)
	if err != nil {
		t.Fatal(err)
	}
	proof.ProofDigest = digest
	return proof
}

func TestProveAbsenceNeverWrittenAndOfflineFile(t *testing.T) {
	ledger := NewLedger()
	other := fixtureRow("other-1", "other", 0, temporal.Finite(10), 10, temporal.Infinity(), 1, "seed-other", false, `1`)
	appendFixtureReceipt(t, ledger, 1, 10, "seed-other", []Change{{
		Key: "other", ValidFrom: 0, ValidTo: temporal.Finite(10), Created: []string{"other-1"},
	}})

	proof, err := ProveAbsence([]temporal.Row{other}, ledger, "ghost", 5, 10)
	if err != nil {
		t.Fatal(err)
	}
	if proof.Kind != AbsenceNeverWritten {
		t.Fatalf("kind = %q, want %q", proof.Kind, AbsenceNeverWritten)
	}
	if proof.Generation.Sequence != 1 || proof.Generation.Root != ledger.Root() {
		t.Fatalf("generation observation %+v does not bind ledger root", proof.Generation)
	}
	if proof.Predecessor != nil || proof.Successor != nil || len(proof.KeyRows) != 0 {
		t.Fatalf("never-written proof must have empty evidence: %+v", proof)
	}
	if err := VerifyAbsenceProof(proof); err != nil {
		t.Fatalf("verify in-memory proof: %v", err)
	}

	// JSON round trip (the export format an auditor receives).
	encoded, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	var decoded AbsenceProof
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := VerifyAbsenceProof(decoded); err != nil {
		t.Fatalf("verify JSON-roundtripped proof: %v", err)
	}

	path := filepath.Join(t.TempDir(), "ghost-absence.json")
	if err := WriteAbsenceProofFile(path, proof); err != nil {
		t.Fatal(err)
	}
	fileProof, err := VerifyAbsenceProofFile(path)
	if err != nil {
		t.Fatalf("verify proof file: %v", err)
	}
	if fileProof.Kind != AbsenceNeverWritten || fileProof.ProofDigest != proof.ProofDigest {
		t.Fatalf("file proof mismatch: %+v", fileProof.Summary())
	}
}

func TestProveAbsenceTombstoneAndLiveRejection(t *testing.T) {
	ledger := NewLedger()
	seed := fixtureRow("tomb-1", "tomb", 0, temporal.Finite(100), 100, temporal.Finite(200), 1, "seed-tomb", false, `{"v":1}`)
	tomb := fixtureRow("tomb-2", "tomb", 0, temporal.Finite(100), 200, temporal.Infinity(), 2, "erase-tomb", true, `null`)
	appendFixtureReceipt(t, ledger, 1, 100, "seed-tomb", []Change{{
		Key: "tomb", ValidFrom: 0, ValidTo: temporal.Finite(100), Created: []string{"tomb-1"},
	}})
	appendFixtureReceipt(t, ledger, 2, 200, "erase-tomb", []Change{{
		Key: "tomb", ValidFrom: 0, ValidTo: temporal.Finite(100), Closed: []string{"tomb-1"}, Created: []string{"tomb-2"},
	}})
	rows := []temporal.Row{seed, tomb}

	proof, err := ProveAbsence(rows, ledger, "tomb", 50, 250)
	if err != nil {
		t.Fatal(err)
	}
	if proof.Kind != AbsenceTombstone {
		t.Fatalf("kind = %q want tombstone", proof.Kind)
	}
	if proof.TombstoneRow == nil || proof.TombstoneRow.ID != "tomb-2" || !proof.TombstoneRow.Tombstone {
		t.Fatalf("tombstone evidence wrong: %+v", proof.TombstoneRow)
	}
	if proof.Predecessor == nil || proof.Predecessor.ID != "tomb-2" {
		t.Fatalf("tombstone row must be the clamping predecessor: %+v", proof.Predecessor)
	}
	if err := VerifyAbsenceProof(proof); err != nil {
		t.Fatalf("verify tombstone proof: %v", err)
	}

	// At the earlier recorded instant the seed is a live visible row: no
	// absence proof may be issued.
	if _, err := ProveAbsence(rows, ledger, "tomb", 50, 150); err == nil {
		t.Fatal("expected live-visible point to be rejected")
	}

	// Export the proof artifact first, then append a later fact: the old
	// file and the sealed proof must remain byte-stable and verifiable.
	path := filepath.Join(t.TempDir(), "tomb-absence.json")
	if err := WriteAbsenceProofFile(path, proof); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	appendFixtureReceipt(t, ledger, 3, 300, "late-seed", []Change{{
		Key: "late", ValidFrom: 0, ValidTo: temporal.Finite(10), Created: []string{"late-1"},
	}})
	if err := VerifyAbsenceProof(proof); err != nil {
		t.Fatalf("old proof invalid after append: %v", err)
	}
	if _, err := VerifyAbsenceProofFile(path); err != nil {
		t.Fatalf("old proof file invalid after append: %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("later commit rewrote the exported old proof file")
	}
}

func TestProveAbsenceOtherRecordedTimeFutureAndClosed(t *testing.T) {
	// A fact first recorded after the target known time: the generation root
	// at R is Genesis and the row is explained by the extension chain.
	ledger := NewLedger()
	future := fixtureRow("fut-1", "future", 0, temporal.Finite(100), 200, temporal.Infinity(), 1, "future-seed", false, `"later"`)
	appendFixtureReceipt(t, ledger, 1, 200, "future-seed", []Change{{
		Key: "future", ValidFrom: 0, ValidTo: temporal.Finite(100), Created: []string{"fut-1"},
	}})
	proof, err := ProveAbsence([]temporal.Row{future}, ledger, "future", 50, 100)
	if err != nil {
		t.Fatal(err)
	}
	if proof.Kind != AbsenceOtherRecordedTime {
		t.Fatalf("kind = %q want other_recorded_time", proof.Kind)
	}
	if proof.Generation.Sequence != 0 || proof.Generation.Root != GenesisRoot {
		t.Fatalf("expected genesis generation, got %+v", proof.Generation)
	}
	if len(proof.Alternatives) != 1 || proof.Alternatives[0].Row.ID != "fut-1" ||
		proof.Alternatives[0].RecordedStatus != RecordedStatusFuture {
		t.Fatalf("alternative evidence wrong: %+v", proof.Alternatives)
	}
	if proof.HistoryChain.FinalRoot != ledger.Root() {
		t.Fatal("history chain must reach the producing root")
	}
	if err := VerifyAbsenceProof(proof); err != nil {
		t.Fatalf("verify future-recorded proof: %v", err)
	}

	// A covering row whose recorded interval closed before R: the closed
	// alternative branch and closure endpoint binding.
	closedLedger := NewLedger()
	old := fixtureRow("closed-1", "closed", 0, temporal.Finite(100), 100, temporal.Finite(200), 1, "closed-seed", false, `1`)
	appendFixtureReceipt(t, closedLedger, 1, 100, "closed-seed", []Change{{
		Key: "closed", ValidFrom: 0, ValidTo: temporal.Finite(100), Created: []string{"closed-1"},
	}})
	appendFixtureReceipt(t, closedLedger, 2, 200, "close-only", []Change{{
		Key: "closed", ValidFrom: 0, ValidTo: temporal.Finite(100), Closed: []string{"closed-1"},
	}})
	closedProof, err := ProveAbsence([]temporal.Row{old}, closedLedger, "closed", 50, 250)
	if err != nil {
		t.Fatal(err)
	}
	if closedProof.Kind != AbsenceOtherRecordedTime || len(closedProof.Alternatives) != 1 ||
		closedProof.Alternatives[0].RecordedStatus != RecordedStatusClosed {
		t.Fatalf("closed alternative classification wrong: %+v kind=%q", closedProof.Alternatives, closedProof.Kind)
	}
	if err := VerifyAbsenceProof(closedProof); err != nil {
		t.Fatalf("verify closed-recorded proof: %v", err)
	}
}

func TestProveAbsenceValidGapBracketedByNeighbors(t *testing.T) {
	ledger := NewLedger()
	left := fixtureRow("gap-left", "gap", 0, temporal.Finite(10), 100, temporal.Infinity(), 1, "gap-left-req", false, `"a"`)
	right := fixtureRow("gap-right", "gap", 20, temporal.Finite(30), 110, temporal.Infinity(), 2, "gap-right-req", false, `"b"`)
	appendFixtureReceipt(t, ledger, 1, 100, "gap-left-req", []Change{{
		Key: "gap", ValidFrom: 0, ValidTo: temporal.Finite(10), Created: []string{"gap-left"},
	}})
	appendFixtureReceipt(t, ledger, 2, 110, "gap-right-req", []Change{{
		Key: "gap", ValidFrom: 20, ValidTo: temporal.Finite(30), Created: []string{"gap-right"},
	}})
	proof, err := ProveAbsence([]temporal.Row{left, right}, ledger, "gap", 15, 120)
	if err != nil {
		t.Fatal(err)
	}
	if proof.Kind != AbsenceValidGap {
		t.Fatalf("kind = %q want valid_gap", proof.Kind)
	}
	if proof.Predecessor == nil || proof.Predecessor.ID != "gap-left" ||
		!proof.Predecessor.Valid.Contains(9) || proof.Predecessor.Valid.Contains(15) {
		t.Fatalf("predecessor does not clamp 15 from below: %+v", proof.Predecessor)
	}
	if proof.Successor == nil || proof.Successor.ID != "gap-right" ||
		!proof.Successor.Valid.Contains(20) || proof.Successor.Valid.Contains(15) {
		t.Fatalf("successor does not clamp 15 from above: %+v", proof.Successor)
	}
	if err := VerifyAbsenceProof(proof); err != nil {
		t.Fatalf("verify gap proof: %v", err)
	}

	// A re-sealed proof that omits a chain-known row must be rejected by the
	// completeness binding even though its self-digest is valid.
	omitted := proof
	omitted.KeyRows = []temporal.Row{proof.KeyRows[0]}
	omitted = resealForTest(t, omitted)
	if err := VerifyAbsenceProof(omitted); err == nil {
		t.Fatal("proof omitting a receipt-introduced key row must fail verification")
	}

	// A re-sealed proof with swapped neighbor geometry must fail the
	// recomputed bracket comparison.
	swapped := proof
	swapped.Predecessor, swapped.Successor = proof.Successor, proof.Predecessor
	swapped = resealForTest(t, swapped)
	if err := VerifyAbsenceProof(swapped); err == nil {
		t.Fatal("proof with swapped brackets must fail verification")
	}
}

func TestVerifyAbsenceProofDetectsTampering(t *testing.T) {
	ledger := NewLedger()
	row := fixtureRow("k-1", "k", 0, temporal.Finite(10), 10, temporal.Infinity(), 1, "req", false, `1`)
	receipt := appendFixtureReceipt(t, ledger, 1, 10, "req", []Change{{
		Key: "k", ValidFrom: 0, ValidTo: temporal.Finite(10), Created: []string{"k-1"},
	}})
	proof, err := ProveAbsence([]temporal.Row{row}, ledger, "ghost", 5, 10)
	if err != nil {
		t.Fatal(err)
	}

	// Mutating the verdict without re-sealing breaks the proof digest.
	tamperedKind := proof
	tamperedKind.Kind = AbsenceTombstone
	if err := VerifyAbsenceProof(tamperedKind); err == nil {
		t.Fatal("kind tampering must be detected")
	}

	// Mutating a receipt breaks the chain root check (and the seal).
	tamperedChain := proof
	tamperedChain.GenerationChain.Receipts[0] = receipt
	tamperedChain.GenerationChain.Receipts[0].Changes[0].Reason = "forged"
	if err := VerifyAbsenceProof(tamperedChain); err == nil {
		t.Fatal("receipt tampering must be detected")
	}

	// Missing digest and wrong format are rejected outright.
	noDigest := proof
	noDigest.ProofDigest = ""
	if err := VerifyAbsenceProof(noDigest); err == nil {
		t.Fatal("proof without digest must fail")
	}
	badFormat := proof
	badFormat.Format = "something-else"
	if err := VerifyAbsenceProof(badFormat); err == nil {
		t.Fatal("wrong format must fail")
	}
}

func TestAbsenceProofSummaryClamp(t *testing.T) {
	proof := AbsenceProof{
		Format: AbsenceProofFormat, Key: "k", ValidAt: 15, RecordedAt: 100,
		Kind:        AbsenceValidGap,
		Predecessor: &temporal.Row{Valid: temporal.MustInterval(0, temporal.Finite(10))},
		Successor:   &temporal.Row{Valid: temporal.MustInterval(20, temporal.Finite(30))},
	}
	summary := proof.Summary()
	if summary.HasPredecessor != true || summary.HasSuccessor != true {
		t.Fatalf("bracket flags wrong: %+v", summary)
	}
	if want := "[0,10) around valid_at=15 with [20,30)"; summary.Clamp != want {
		t.Fatalf("clamp description = %q want %q", summary.Clamp, want)
	}
}
