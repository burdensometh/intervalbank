package engine

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"intervalbank/audit"
	"intervalbank/query"
	"intervalbank/tx"
	"intervalbank/write"
)

func corr(t *testing.T, key string, from, to int64, value string) write.Correction {
	t.Helper()
	end := to
	correction, err := MakeCorrection(key, from, &end, []byte(value), false, "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	return correction
}

func TestHistoricalCorrectionPreservesEarlierKnowledge(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "seed", RecordedAt: 100, Corrections: []write.Correction{corr(t, "price", 0, 100, `10`)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "fix", RecordedAt: 200, Corrections: []write.Correction{corr(t, "price", 20, 40, `8`)}}); err != nil {
		t.Fatal(err)
	}
	before, _ := bank.Query("price", 30, 150)
	after, _ := bank.Query("price", 30, 250)
	outside, _ := bank.Query("price", 50, 250)
	if before.Row.Value.String() != `10` || after.Row.Value.String() != `8` || outside.Row.Value.String() != `10` {
		t.Fatalf("unexpected views before=%#v after=%#v outside=%#v", before, after, outside)
	}
	diff, err := bank.Compare("price", 30, 150, 250)
	if err != nil || !diff.Changed || len(diff.Explanation) != 1 {
		t.Fatalf("difference lacks correction explanation: %#v %v", diff, err)
	}
	if report := bank.Verify(); !report.Healthy {
		t.Fatalf("verification failed: %#v", report)
	}
}

func TestProtocolContinuesAfterBadLine(t *testing.T) {
	bank, _ := Open(filepath.Join(t.TempDir(), "bank"))
	input := strings.NewReader("not-json\n" + `{"op":"stats"}` + "\n")
	var output bytes.Buffer
	if err := Serve(bank, input, &output); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(&output)
	var first, second Response
	if err := decoder.Decode(&first); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&second); err != nil {
		t.Fatal(err)
	}
	if first.OK || !second.OK {
		t.Fatalf("unexpected responses: %#v %#v", first, second)
	}
}

func TestExportProofAndRecordedTimeline(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	bank, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "seed", RecordedAt: 10, Corrections: []write.Correction{corr(t, "status", 0, 100, `"old"`)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "fix", RecordedAt: 20, Corrections: []write.Correction{corr(t, "status", 0, 100, `"new"`)}}); err != nil {
		t.Fatal(err)
	}
	timeline, err := bank.RecordedTimeline("status", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(timeline) != 2 || timeline[0].Value.String() != `"old"` || timeline[1].Value.String() != `"new"` {
		t.Fatalf("unexpected recorded timeline: %#v", timeline)
	}
	history := bank.History("status")
	var currentID string
	for _, row := range history {
		if row.Current() {
			currentID = row.ID
		}
	}
	proof, err := bank.Proof(currentID)
	if err != nil {
		t.Fatal(err)
	}
	if err := audit.VerifyRowProof(proof, history); err != nil {
		t.Fatal(err)
	}
	exportPath := filepath.Join(t.TempDir(), "generation.json")
	if _, err := bank.Export(exportPath); err != nil {
		t.Fatal(err)
	}
	envelope, err := tx.ReadExport(exportPath)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := tx.RestoreExport(filepath.Join(t.TempDir(), "restored"), envelope)
	if err != nil {
		t.Fatal(err)
	}
	result, err := query.Point(restored.Snapshot(), "status", 50, 25)
	if err != nil || result.Row.Value.String() != `"new"` {
		t.Fatalf("restored result %#v err=%v", result, err)
	}
}

func TestLegacyFixtureAndSmallWorkload(t *testing.T) {
	fixture := filepath.Join("..", "examples", "legacy-v1.json")
	if _, err := os.Stat(fixture); err != nil {
		t.Fatal(err)
	}
	bank, err := Open(filepath.Join(t.TempDir(), "legacy"))
	if err != nil {
		t.Fatal(err)
	}
	importResult, err := bank.LoadLegacyV1(fixture, "legacy", tx.FaultNone)
	if err != nil {
		t.Fatal(err)
	}
	result, err := bank.Query("price/A", 10, 100)
	if err != nil || !result.Found || result.Row.Value.String() != `{"amount":12,"currency":"USD"}` {
		t.Fatalf("legacy boundary result %#v err=%v", result, err)
	}
	// The original known time (100) must already return a non-genesis root,
	// and every legacy row must carry a verifiable import proof.
	if result.AuditRoot == audit.GenesisRoot {
		t.Fatalf("legacy view at recorded=100 still reports the genesis root")
	}
	if len(importResult.ImportedReceipts) != 2 ||
		importResult.ImportedReceipts[0].RecordedAt != 100 ||
		importResult.ImportedReceipts[1].RecordedAt != 101 {
		t.Fatalf("import did not preserve per-row known times: %#v", importResult.ImportedReceipts)
	}
	history := bank.History("")
	for _, row := range history {
		proof, err := bank.Proof(row.ID)
		if err != nil {
			t.Fatalf("legacy row %s has no import proof: %v", row.ID, err)
		}
		if err := audit.VerifyRowProof(proof, history); err != nil {
			t.Fatalf("legacy row %s proof does not verify: %v", row.ID, err)
		}
	}
	if report := bank.Verify(); !report.Healthy {
		t.Fatalf("verification failed after legacy import: %#v", report.Problems)
	}
	workload, err := RunRepresentativeWorkload(WorkloadConfig{Keys: 4, Revisions: 3, Queries: 50, ValidWidth: 100})
	if err != nil {
		t.Fatal(err)
	}
	if !workload.Equivalent || workload.IndexedCandidates >= workload.ReferenceScanned {
		t.Fatalf("workload did not preserve correctness and pruning: %#v", workload)
	}
}
