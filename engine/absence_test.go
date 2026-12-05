package engine

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"intervalbank/audit"
	"intervalbank/tx"
	"intervalbank/write"
)

// absenceBank builds a deterministic history exercising every absence
// classification against the real commit/planner/ledger stack:
//
//	seq1 t=100  acct [0,100)="live", tomb [0,100)="keep"
//	seq2 t=200  tomb [0,100) tombstone (closes the seed)
//	seq3 t=300  future [0,100)="later"            (known time 150 predates it)
//	seq4 t=400  gap [0,10)="a"
//	seq5 t=500  gap [20,30)="b"
func absenceBank(t *testing.T) *Engine {
	t.Helper()
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "seed", RecordedAt: 100, Corrections: []write.Correction{
		corr(t, "acct", 0, 100, `"live"`),
		corr(t, "tomb", 0, 100, `"keep"`),
	}}); err != nil {
		t.Fatal(err)
	}
	tomb := corr(t, "tomb", 0, 100, `null`)
	tomb.Tombstone = true
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "erase", RecordedAt: 200, Corrections: []write.Correction{tomb}}); err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "future-seed", RecordedAt: 300, Corrections: []write.Correction{
		corr(t, "future", 0, 100, `"later"`),
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "gap-left", RecordedAt: 400, Corrections: []write.Correction{
		corr(t, "gap", 0, 10, `"a"`),
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "gap-right", RecordedAt: 500, Corrections: []write.Correction{
		corr(t, "gap", 20, 30, `"b"`),
	}}); err != nil {
		t.Fatal(err)
	}
	if report := bank.Verify(); !report.Healthy {
		t.Fatalf("baseline bank must verify healthy: %#v", report.Problems)
	}
	return bank
}

func TestAbsenceProofAllDistinctionsAndVerification(t *testing.T) {
	bank := absenceBank(t)
	snapshot := bank.database.Snapshot()

	// 1. Never written: a key with no rows and no receipt change.
	ghost, err := bank.AbsenceProof("ghost", 50, 600)
	if err != nil {
		t.Fatal(err)
	}
	if ghost.Kind != audit.AbsenceNeverWritten {
		t.Fatalf("ghost kind=%q", ghost.Kind)
	}
	if err := audit.VerifyAbsenceProof(ghost); err != nil {
		t.Fatal(err)
	}

	// 2. Tombstone: the visible row at (tomb,50,250) is a deletion.
	tombProof, err := bank.AbsenceProof("tomb", 50, 250)
	if err != nil {
		t.Fatal(err)
	}
	if tombProof.Kind != audit.AbsenceTombstone || tombProof.TombstoneRow == nil || !tombProof.TombstoneRow.Tombstone {
		t.Fatalf("tomb proof wrong: kind=%q tomb=%+v", tombProof.Kind, tombProof.TombstoneRow)
	}
	if err := audit.VerifyAbsenceProof(tombProof); err != nil {
		t.Fatal(err)
	}
	queryResult, err := bank.Query("tomb", 50, 250)
	if err != nil || queryResult.Found || !queryResult.Deleted || queryResult.Row == nil || !queryResult.Row.Tombstone {
		t.Fatalf("reference query should report the tombstone: %#v err=%v", queryResult, err)
	}
	// The generation root must equal the root a reader at recorded 250 sees.
	if tombProof.Generation.Root != snapshot.Ledger.RootAtRecorded(250) || tombProof.Generation.Sequence != 2 {
		t.Fatalf("tomb generation bound wrong: %+v vs root-at-250 %s", tombProof.Generation, snapshot.Ledger.RootAtRecorded(250))
	}

	// 3. Only at another recorded time: at R=150 the future key's only row
	// is recorded from 300; the generation root is the seq1 root.
	futureProof, err := bank.AbsenceProof("future", 50, 150)
	if err != nil {
		t.Fatal(err)
	}
	if futureProof.Kind != audit.AbsenceOtherRecordedTime || len(futureProof.Alternatives) != 1 {
		t.Fatalf("future proof wrong: %q %+v", futureProof.Kind, futureProof.Alternatives)
	}
	if futureProof.Alternatives[0].RecordedStatus != audit.RecordedStatusFuture {
		t.Fatalf("expected future_recorded status: %+v", futureProof.Alternatives[0])
	}
	if futureProof.Generation.Sequence != 1 || futureProof.Generation.Root != snapshot.Ledger.RootAtRecorded(150) {
		t.Fatalf("future generation not bound to root at 150: %+v", futureProof.Generation)
	}
	if err := audit.VerifyAbsenceProof(futureProof); err != nil {
		t.Fatal(err)
	}

	// 4. Genuine valid gap: neighbors [0,10) and [20,30) clamp 15.
	gapProof, err := bank.AbsenceProof("gap", 15, 600)
	if err != nil {
		t.Fatal(err)
	}
	if gapProof.Kind != audit.AbsenceValidGap {
		t.Fatalf("gap kind=%q", gapProof.Kind)
	}
	if gapProof.Predecessor == nil || gapProof.Predecessor.ID == "" ||
		gapProof.Predecessor.Valid.From != 0 || gapProof.Predecessor.Valid.To.Infinite ||
		gapProof.Predecessor.Valid.To.Value != 10 {
		t.Fatalf("gap predecessor wrong: %+v", gapProof.Predecessor)
	}
	if gapProof.Successor == nil || gapProof.Successor.Valid.From != 20 || gapProof.Successor.Valid.To.Value != 30 {
		t.Fatalf("gap successor wrong: %+v", gapProof.Successor)
	}
	if err := audit.VerifyAbsenceProof(gapProof); err != nil {
		t.Fatal(err)
	}

	// A live-visible point must not produce an absence proof.
	if _, err := bank.AbsenceProof("acct", 50, 250); err == nil {
		t.Fatal("live visible acct point must be rejected for absence proof")
	}

	// Every proof must survive a JSON marshal/unmarshal and re-verify.
	for name, proof := range map[string]audit.AbsenceProof{
		"ghost": ghost, "tomb": tombProof, "future": futureProof, "gap": gapProof,
	} {
		encoded, err := json.Marshal(proof)
		if err != nil {
			t.Fatal(err)
		}
		var decoded audit.AbsenceProof
		if err := json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatalf("%s round trip: %v", name, err)
		}
		if err := audit.VerifyAbsenceProof(decoded); err != nil {
			t.Fatalf("%s round-tripped proof verify: %v", name, err)
		}
	}
}

func TestAbsenceProofFileProtocolExportAndImmutability(t *testing.T) {
	bank := absenceBank(t)
	proofDir := t.TempDir()
	ghostPath := filepath.Join(proofDir, "ghost.json")
	tombPath := filepath.Join(proofDir, "tomb.json")
	gapPath := filepath.Join(proofDir, "gap.json")

	ghostProof, receipt, err := bank.WriteAbsenceProofFile(ghostPath, "ghost", 50, 600)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Kind != audit.AbsenceNeverWritten || receipt.ProofDigest != ghostProof.ProofDigest || receipt.Bytes <= 0 {
		t.Fatalf("file receipt wrong: %+v", receipt)
	}
	if _, _, err := bank.WriteAbsenceProofFile(tombPath, "tomb", 50, 250); err != nil {
		t.Fatal(err)
	}
	if _, _, err := bank.WriteAbsenceProofFile(gapPath, "gap", 15, 600); err != nil {
		t.Fatal(err)
	}
	ghostBytes, err := os.ReadFile(ghostPath)
	if err != nil {
		t.Fatal(err)
	}

	// Export the same generation and cross-bind the proofs to the envelope.
	exportPath := filepath.Join(t.TempDir(), "generation.json")
	if _, err := bank.Export(exportPath); err != nil {
		t.Fatal(err)
	}
	envelope, err := tx.ReadExport(exportPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, proof := range []audit.AbsenceProof{ghostProof, mustReadProof(t, tombPath), mustReadProof(t, gapPath)} {
		if err := tx.VerifyAbsenceProofExport(proof, envelope); err != nil {
			t.Fatalf("export cross-binding failed for %s: %v", proof.Key, err)
		}
	}

	// Drive the JSON-lines protocol: write via absence_proof with proof_path,
	// verify the file via verify_absence_proof, and cross-check the export.
	commandInput := bytes.NewBufferString(
		`{"op":"absence_proof","key":"future","valid_at":50,"recorded_at":150,"proof_path":"` + filepath.Join(proofDir, "future.json") + `"}` + "\n" +
			`{"op":"verify_absence_proof","proof_path":"` + tombPath + `"}` + "\n" +
			`{"op":"verify_absence_proof","proof_path":"` + ghostPath + `","export_path":"` + exportPath + `"}` + "\n",
	)
	var output bytes.Buffer
	if err := Serve(bank, commandInput, &output); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(&output)
	var responses []Response
	for decoder.More() {
		var response Response
		if err := decoder.Decode(&response); err != nil {
			t.Fatal(err)
		}
		responses = append(responses, response)
	}
	if len(responses) != 3 {
		t.Fatalf("expected 3 responses, got %d: %s", len(responses), output.String())
	}
	if !responses[0].OK {
		t.Fatalf("absence_proof protocol failed: %s", responses[0].Error)
	}
	firstResult := responses[0].Result.(map[string]any)
	if firstResult["kind"] != string(audit.AbsenceOtherRecordedTime) {
		t.Fatalf("protocol absence kind = %v", firstResult["kind"])
	}
	if !responses[1].OK || responses[1].Result.(map[string]any)["verified"] != true {
		t.Fatalf("verify_absence_proof file response wrong: %+v", responses[1])
	}
	ghostVerify := responses[2].Result.(map[string]any)
	if !responses[2].OK || ghostVerify["verified"] != true || ghostVerify["export_bound"] != true {
		t.Fatalf("export-bound verification wrong: %+v", responses[2])
	}

	// Inline proof verification through the engine command.
	tombProof := mustReadProof(t, tombPath)
	inline, err := json.Marshal(tombProof)
	if err != nil {
		t.Fatal(err)
	}
	report, err := bank.VerifyAbsenceCommand(Command{Op: "verify_absence_proof", Proof: inline})
	if err != nil || !report.Verified || report.Kind != audit.AbsenceTombstone {
		t.Fatalf("inline verify wrong: %+v err=%v", report, err)
	}

	// A corrupted proof file must be rejected offline.
	corruptPath := filepath.Join(proofDir, "corrupt.json")
	corruptJSON := bytes.Replace(ghostBytes, []byte(`"kind": "never_written"`), []byte(`"kind": "tombstone"`), 1)
	if err := os.WriteFile(corruptPath, corruptJSON, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := audit.VerifyAbsenceProofFile(corruptPath); err == nil {
		t.Fatal("tampered proof file must fail offline verification")
	}

	// Add a new fact AFTER the old proofs were exported. The old proof file
	// must stay byte-identical and still verify standalone; the old proof is
	// no longer bound to the new export tip (it attests its own generation).
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "late-acct-fix", RecordedAt: 700, Corrections: []write.Correction{
		corr(t, "acct", 0, 100, `"updated"`),
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := audit.VerifyAbsenceProofFile(ghostPath); err != nil {
		t.Fatalf("old ghost proof must remain valid after new commit: %v", err)
	}
	ghostBytesAfter, err := os.ReadFile(ghostPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(ghostBytes, ghostBytesAfter) {
		t.Fatal("new commit altered the previously exported absence proof file")
	}
	oldGhost := mustReadProof(t, ghostPath)
	if oldGhost.ProofDigest != ghostProof.ProofDigest {
		t.Fatal("old proof digest changed after later facts")
	}

	newExportPath := filepath.Join(t.TempDir(), "generation-after.json")
	if _, err := bank.Export(newExportPath); err != nil {
		t.Fatal(err)
	}
	newEnvelope, err := tx.ReadExport(newExportPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.VerifyAbsenceProofExport(ghostProof, newEnvelope); err == nil {
		t.Fatal("old proof must not bind to a later export tip")
	}

	// A freshly produced proof for the same never-written key seals to the new
	// production root and is a distinct artifact; the old one is untouched.
	newGhost, err := bank.AbsenceProof("ghost", 50, 700)
	if err != nil {
		t.Fatal(err)
	}
	if newGhost.ProofDigest == ghostProof.ProofDigest || newGhost.HistoryChain.FinalSequence != 6 {
		t.Fatalf("new proof should seal to seq 6: old=%s new=%s seq=%d",
			ghostProof.ProofDigest, newGhost.ProofDigest, newGhost.HistoryChain.FinalSequence)
	}
	if err := audit.VerifyAbsenceProof(newGhost); err != nil {
		t.Fatal(err)
	}
}

func mustReadProof(t *testing.T, path string) audit.AbsenceProof {
	t.Helper()
	proof, err := audit.VerifyAbsenceProofFile(path)
	if err != nil {
		t.Fatalf("read/verify proof %s: %v", path, err)
	}
	return proof
}

// TestAbsenceProofOnLegacyImport covers the v1 migration shape: one seq-1
// receipt introducing several rows per key with original recorded times.
// The migrated state must pass full verification and absence proofs must bind.
func TestAbsenceProofOnLegacyImport(t *testing.T) {
	fixture := filepath.Join("..", "examples", "legacy-v1.json")
	if _, err := os.Stat(fixture); err != nil {
		t.Skipf("legacy fixture unavailable: %v", err)
	}
	bank, err := Open(filepath.Join(t.TempDir(), "legacy-bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bank.LoadLegacyV1(fixture, "legacy-import"); err != nil {
		t.Fatal(err)
	}
	if report := bank.Verify(); !report.Healthy {
		t.Fatalf("legacy bank should verify healthy after identity stamping: %#v", report.Problems)
	}

	// A key absent from the legacy envelope is never_written; its generation
	// root at recorded 100 predates the import receipt (max recorded 101).
	ghost, err := bank.AbsenceProof("legacy-ghost", 1, 100)
	if err != nil {
		t.Fatal(err)
	}
	if ghost.Kind != audit.AbsenceNeverWritten || ghost.Generation.Sequence != 0 {
		t.Fatalf("legacy ghost proof wrong: kind=%q gen=%+v", ghost.Kind, ghost.Generation)
	}
	if err := audit.VerifyAbsenceProof(ghost); err != nil {
		t.Fatal(err)
	}

	// price/A covers [0,10) and [10,+inf); valid instant -1 is below both,
	// so the first interval is the clamping successor.
	gap, err := bank.AbsenceProof("price/A", -1, 100)
	if err != nil {
		t.Fatal(err)
	}
	if gap.Kind != audit.AbsenceValidGap || gap.Successor == nil || gap.Successor.Valid.From != 0 {
		t.Fatalf("legacy price/A gap proof wrong: %+v kind=%q", gap.Successor, gap.Kind)
	}
	if err := audit.VerifyAbsenceProof(gap); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "legacy-price.json")
	if _, _, err := bank.WriteAbsenceProofFile(path, "price/A", -1, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := audit.VerifyAbsenceProofFile(path); err != nil {
		t.Fatal(err)
	}
}
