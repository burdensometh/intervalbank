package engine

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"intervalbank/audit"
	"intervalbank/tx"
	"intervalbank/write"
)

func wireCorrect(key string, from, to int64, value string) WireCorrection {
	return WireCorrection{Key: key, ValidFrom: from, ValidTo: &to, Value: json.RawMessage(value), Reason: "test"}
}

func runLines(t *testing.T, bank *Engine, lines ...string) []Response {
	t.Helper()
	var output bytes.Buffer
	if err := Serve(bank, strings.NewReader(strings.Join(lines, "\n")+"\n"), &output); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(&output)
	var responses []Response
	for {
		var response Response
		if err := decoder.Decode(&response); err != nil {
			break
		}
		responses = append(responses, response)
	}
	return responses
}

func wireJSON(value any) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

// The full requirement set exercised through the public JSON-lines protocol:
// hidden before maturity, no early processing, visible at publication, and the
// original application time retained, with a healthy verification afterwards.
func TestDeferredProtocolLifecycle(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	responses := runLines(t, bank,
		`{"op":"correct","request_id":"seed","recorded_at":100,"corrections":[`+wireJSON(wireCorrect("p", 0, 100, `10`))+`]}`,
		`{"op":"register_deferred","request_id":"d1","applied_at":120,"matures_at":300,"corrections":[`+wireJSON(wireCorrect("p", 10, 20, `5`))+`]}`,
		`{"op":"query","key":"p","valid_at":15,"recorded_at":250}`,
		`{"op":"process_deferred","now":250}`,
		`{"op":"query","key":"p","valid_at":15,"recorded_at":250}`,
		`{"op":"process_deferred","now":300}`,
		`{"op":"query","key":"p","valid_at":15,"recorded_at":300}`,
		`{"op":"deferred_status","request_id":"d1"}`,
		`{"op":"verify"}`,
	)
	for idx, response := range responses {
		if !response.OK {
			t.Fatalf("line %d failed: %s", idx, response.Error)
		}
	}
	queryBefore := responses[2].Result.(map[string]any)
	if queryBefore["row"].(map[string]any)["value"].(float64) != 10 {
		t.Fatalf("pending group leaked before maturity")
	}
	earlyProcess := responses[3].Result.(map[string]any)
	if earlyProcess["considered"].(float64) != 0 {
		t.Fatalf("process before maturity considered work")
	}
	queryAfter := responses[6].Result.(map[string]any)
	if queryAfter["row"].(map[string]any)["value"].(float64) != 5 {
		t.Fatalf("correction not visible at publication")
	}
	status := responses[7].Result.(map[string]any)
	if status["applied_at"].(float64) != 120 || status["status"] != "active" {
		t.Fatalf("application time or status wrong: %#v", status)
	}
	verify := responses[8].Result.(map[string]any)
	if verify["healthy"] != true {
		t.Fatalf("verify unhealthy after deferred activation: %#v", verify)
	}
}

// Activated rows remain provable through the standard audit proof machinery,
// and an export/restore round-trip preserves the deferred registry while
// pending groups stay hidden from the fact rows.
func TestDeferredExportRestoreAndProof(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	bank, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{
		RequestID: "seed", RecordedAt: 100,
		Corrections: []write.Correction{corr(t, "p", 0, 100, `10`)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := bank.RegisterDeferred(tx.DeferredRequest{
		RequestID: "pending-1", AppliedAt: 110, MaturesAt: 500,
		Corrections: []write.Correction{corr(t, "p", 30, 40, `8`)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := bank.RegisterDeferred(tx.DeferredRequest{
		RequestID: "due-1", AppliedAt: 120, MaturesAt: 300,
		Corrections: []write.Correction{corr(t, "p", 10, 20, `5`)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := bank.ProcessDeferred(300); err != nil {
		t.Fatal(err)
	}
	// Every current row introduced by the deferred activation has a valid proof.
	history := bank.History("p")
	for _, row := range history {
		if !row.Current() {
			continue
		}
		proof, err := bank.Proof(row.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err := audit.VerifyRowProof(proof, history); err != nil {
			t.Fatalf("proof for activated row %s: %v", row.ID, err)
		}
	}
	exportPath := filepath.Join(t.TempDir(), "export.json")
	summary, err := bank.Export(exportPath)
	if err != nil {
		t.Fatal(err)
	}
	if summary.DeferredGroups != 2 {
		t.Fatalf("export summary missing deferred groups: %#v", summary)
	}
	envelope, err := tx.ReadExport(exportPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(envelope.Deferred) != 2 {
		t.Fatalf("export envelope lost deferred registry")
	}
	restored, err := tx.RestoreExport(filepath.Join(t.TempDir(), "restored"), envelope)
	if err != nil {
		t.Fatal(err)
	}
	restoredState := restored.DurableState()
	if len(restoredState.Deferred) != 2 {
		t.Fatalf("restore lost deferred registry")
	}
	validation := tx.ValidateDurableState(restoredState)
	if !validation.Healthy {
		t.Fatalf("restored state unhealthy: %#v", validation.Problems)
	}
	// The still-pending group is not present among fact rows.
	for _, row := range restoredState.Rows {
		if row.Key == "p" && row.Value.String() == `8` {
			t.Fatalf("pending correction leaked into restored rows")
		}
	}
}
