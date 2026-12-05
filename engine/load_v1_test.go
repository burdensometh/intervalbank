package engine

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"intervalbank/temporal"
)

func ibWriteLegacyFile(t *testing.T, rows []temporal.LegacyRow) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "legacy-v1.json")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := temporal.EncodeLegacyV1(file, rows); err != nil {
		t.Fatal(err)
	}
	return path
}

func ibServeJSONL(t *testing.T, bank *Engine, input string) []map[string]any {
	t.Helper()
	var output bytes.Buffer
	if err := Serve(bank, strings.NewReader(input), &output); err != nil {
		t.Fatalf("serve: %v", err)
	}
	decoder := json.NewDecoder(&output)
	var responses []map[string]any
	for decoder.More() {
		var response map[string]any
		if err := decoder.Decode(&response); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		responses = append(responses, response)
	}
	return responses
}

func ibResponseResult(t *testing.T, response map[string]any) map[string]any {
	t.Helper()
	result, ok := response["result"].(map[string]any)
	if !ok {
		t.Fatalf("response has no object result: %#v", response)
	}
	return result
}

func TestLoadV1ProtocolBackfillSkipConflictAndVerify(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	fixture := ibWriteLegacyFile(t, []temporal.LegacyRow{
		{Key: "price/A", ValidFrom: 10, ValidThrough: math.MaxInt64, RecordedAt: 100, Value: json.RawMessage(`"legacy-open"`)},
		{Key: "status/B", ValidFrom: -5, ValidThrough: 5, RecordedAt: 101, Value: json.RawMessage(`"active"`)},
	})
	input := strings.Join([]string{
		`{"op":"correct","request_id":"live","recorded_at":1000,"corrections":[{"key":"price/A","valid_from":5000,"valid_to":6000,"value":"auth-99"}]}`,
		`{"op":"load_v1","path":"` + fixture + `","request_id":"proto-skip","conflict_policy":"skip_keys","batch_size":1}`,
		`{"op":"query","key":"price/A","valid_at":5500,"recorded_at":1100}`,
		`{"op":"query","key":"status/B","valid_at":0,"recorded_at":101}`,
		`{"op":"verify"}`,
	}, "\n") + "\n"

	responses := ibServeJSONL(t, bank, input)
	if len(responses) != 5 {
		t.Fatalf("expected 5 responses, got %d", len(responses))
	}
	for i, response := range responses {
		if ok, _ := response["ok"].(bool); !ok {
			t.Fatalf("response %d failed: %v", i, response["error"])
		}
	}

	load := ibResponseResult(t, responses[1])
	if load["status"] != "completed" || load["imported_rows"].(float64) != 1 || load["skipped_rows"].(float64) != 1 {
		t.Fatalf("unexpected skip load report: %#v", load)
	}
	skipped, _ := load["skipped_keys"].([]any)
	if len(skipped) != 1 || skipped[0].(map[string]any)["key"] != "price/A" {
		t.Fatalf("expected price/A skipped, got %#v", load["skipped_keys"])
	}

	authority := ibResponseResult(t, responses[2])
	row := authority["row"].(map[string]any)
	if row["value"] != "auth-99" {
		t.Fatalf("existing authority overwritten: %#v", row)
	}

	status := ibResponseResult(t, responses[3])
	statusRow := status["row"].(map[string]any)
	if statusRow["value"] != "active" || statusRow["recorded"].(map[string]any)["from"].(float64) != 101 {
		t.Fatalf("legacy status row not preserved: %#v", statusRow)
	}

	verify := ibResponseResult(t, responses[4])
	if healthy, _ := verify["healthy"].(bool); !healthy {
		t.Fatalf("verify unhealthy: %#v", verify["problems"])
	}
}

func TestLoadV1ProtocolRejectLeavesRunningBankUntouched(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	fixture := ibWriteLegacyFile(t, []temporal.LegacyRow{
		{Key: "price/A", ValidFrom: 10, ValidThrough: math.MaxInt64, RecordedAt: 100, Value: json.RawMessage(`"legacy"`)},
		{Key: "clean/K", ValidFrom: 0, ValidThrough: 9, RecordedAt: 50, Value: json.RawMessage(`"clean"`)},
	})
	input := strings.Join([]string{
		`{"op":"correct","request_id":"live","recorded_at":1000,"corrections":[{"key":"price/A","valid_from":5000,"valid_to":6000,"value":"auth"}]}`,
		`{"op":"load_v1","path":"` + fixture + `","request_id":"proto-reject"}`,
		`{"op":"stats"}`,
	}, "\n") + "\n"

	responses := ibServeJSONL(t, bank, input)
	if ok, _ := responses[1]["ok"].(bool); ok {
		t.Fatalf("expected conflict rejection: %#v", responses[1])
	}
	if message, _ := responses[1]["error"].(string); !strings.Contains(message, "conflict") {
		t.Fatalf("error should mention conflict: %q", message)
	}
	stats := ibResponseResult(t, responses[2])
	if stats["sequence"].(float64) != 1 || stats["rows"].(float64) != 1 {
		t.Fatalf("rejected load mutated bank: %#v", stats)
	}
}

func TestLoadV1ProtocolFaultReopenResume(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	bank, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]temporal.LegacyRow, 0, 9)
	for k := 0; k < 4; k++ {
		key := "legacy/K" + string(rune('0'+k))
		rows = append(rows,
			temporal.LegacyRow{Key: key, ValidFrom: 0, ValidThrough: 99, RecordedAt: int64(50 + k*10), Value: json.RawMessage(`{"j":0}`)},
			temporal.LegacyRow{Key: key, ValidFrom: 100, ValidThrough: math.MaxInt64, RecordedAt: int64(60 + k*10), Value: json.RawMessage(`{"j":1}`)},
		)
	}
	rows = append(rows, temporal.LegacyRow{Key: "legacy/T", ValidFrom: -10, ValidThrough: -1, RecordedAt: 77, Value: json.RawMessage(`null`), Deleted: true})
	fixture := ibWriteLegacyFile(t, rows)

	session := func(withFault bool) string {
		load := `{"op":"load_v1","path":"` + fixture + `","request_id":"proto-big","batch_size":2`
		if withFault {
			load += `,"fault":"after_commit_marker","fault_batch":3`
		}
		load += `}`
		lines := []string{
			`{"op":"correct","request_id":"live","recorded_at":1000,"corrections":[{"key":"contract/Z","valid_from":0,"valid_to":100,"value":"live-z"}]}`,
			load,
		}
		if withFault {
			lines = append(lines, `{"op":"reopen"}`)
			lines = append(lines, `{"op":"load_v1","path":"`+fixture+`","request_id":"proto-big","batch_size":2}`)
			lines = append(lines, `{"op":"verify"}`)
		}
		return strings.Join(lines, "\n") + "\n"
	}

	responses := ibServeJSONL(t, bank, session(true))
	// 0 seed, 1 faulted load (ok=false), 2 reopen, 3 resume load, 4 verify.
	if ok, _ := responses[1]["ok"].(bool); ok {
		t.Fatalf("faulted load should report interruption: %#v", responses[1])
	}
	if message, _ := responses[1]["error"].(string); !strings.Contains(message, "injected interruption") {
		t.Fatalf("unexpected fault error: %q", message)
	}
	if ok, _ := responses[2]["ok"].(bool); !ok {
		t.Fatalf("reopen failed: %v", responses[2]["error"])
	}
	resume := ibResponseResult(t, responses[3])
	if resume["status"] != "completed" || resume["completed_batches"].(float64) != 5 {
		t.Fatalf("resume did not finish all batches: %#v", resume)
	}
	sequences, _ := resume["sequences"].([]any)
	if len(sequences) != 5 {
		t.Fatalf("expected 5 sequences, got %#v", resume["sequences"])
	}
	verify := ibResponseResult(t, responses[4])
	if healthy, _ := verify["healthy"].(bool); !healthy {
		t.Fatalf("verify after resume unhealthy: %#v", verify["problems"])
	}

	// A brand-new engine process on the same directory sees the same durable state.
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	report := reopened.Verify()
	if !report.Healthy {
		t.Fatalf("fresh-open verify unhealthy: %v", report.Problems)
	}
	stats := reopened.Stats()
	if stats["sequence"] != uint64(6) || stats["rows"] != 10 {
		t.Fatalf("durable final stats wrong: %#v", stats)
	}

	// A further session against the reopened engine repeats the whole import
	// and must replay every batch without adding rows.
	again := ibServeJSONL(t, reopened, session(false))
	if ok, _ := again[1]["ok"].(bool); !ok {
		t.Fatalf("repeat session load failed: %v", again[1]["error"])
	}
	repeatLoad := ibResponseResult(t, again[1])
	if replayed, _ := repeatLoad["replayed"].(bool); !replayed {
		t.Fatalf("repeat import should be reported replayed: %#v", repeatLoad)
	}
	if stats := reopened.Stats(); stats["sequence"] != uint64(6) || stats["rows"] != 10 {
		t.Fatalf("repeat import changed state: %#v", stats)
	}
}

func TestLoadV1EmptyBankKeepsLegacyInstallPathAndVerifies(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	fixture := ibWriteLegacyFile(t, []temporal.LegacyRow{
		{Key: "price/A", ValidFrom: 0, ValidThrough: 9, RecordedAt: 100, Value: json.RawMessage(`{"amount":10}`)},
		{Key: "price/A", ValidFrom: 10, ValidThrough: math.MaxInt64, RecordedAt: 100, Value: json.RawMessage(`{"amount":12}`)},
	})
	report, err := bank.LoadV1(LoadV1Options{Path: fixture, RequestID: "legacy"})
	if err != nil {
		t.Fatal(err)
	}
	if report.Mode != "empty_v1_install" || len(report.Sequences) != 1 || report.Sequences[0] != 1 {
		t.Fatalf("expected original empty install, got %#v", report)
	}
	if verify := bank.Verify(); !verify.Healthy {
		t.Fatalf("legacy empty install must verify healthy: %v", verify.Problems)
	}

	// Repeating the same plain protocol command after the bank is no longer
	// empty replays the original sequence-one receipt instead of conflicting.
	input := strings.Join([]string{
		`{"op":"load_v1","path":"` + fixture + `","request_id":"legacy"}`,
		`{"op":"load_v1","path":"` + fixture + `","request_id":"legacy"}`,
		`{"op":"stats"}`,
	}, "\n") + "\n"
	responses := ibServeJSONL(t, bank, input)
	for i := 0; i < 2; i++ {
		if ok, _ := responses[i]["ok"].(bool); !ok {
			t.Fatalf("repeat load %d failed: %v", i, responses[i]["error"])
		}
	}
	second := ibResponseResult(t, responses[1])
	if replayed, _ := second["replayed"].(bool); !replayed {
		t.Fatalf("second plain load should replay the legacy install: %#v", second)
	}
	stats := ibResponseResult(t, responses[2])
	if stats["sequence"].(float64) != 1 || stats["rows"].(float64) != 2 {
		t.Fatalf("replay changed the empty-install state: %#v", stats)
	}
}

func TestLoadV1ProtocolEmptyReturnsLegacyReceiptShape(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	fixture := ibWriteLegacyFile(t, []temporal.LegacyRow{
		{Key: "price/A", ValidFrom: 0, ValidThrough: 9, RecordedAt: 100, Value: json.RawMessage(`{"amount":10}`)},
	})
	responses := ibServeJSONL(t, bank, `{"op":"load_v1","path":"`+fixture+`","request_id":"legacy"}`+"\n")
	if len(responses) != 1 || !responses[0]["ok"].(bool) {
		t.Fatalf("unexpected responses: %#v", responses)
	}
	result := ibResponseResult(t, responses[0])
	// The protocol preserves the historical tx.Result receipt fields.
	for _, field := range []string{"sequence", "transaction", "request_id", "request_digest", "recorded_at", "audit_root", "changes", "row_count"} {
		if _, exists := result[field]; !exists {
			t.Fatalf("legacy receipt missing field %q: %#v", field, result)
		}
	}
	if result["sequence"].(float64) != 1 || result["row_count"].(float64) != 1 || result["request_id"] != "legacy" {
		t.Fatalf("unexpected legacy receipt: %#v", result)
	}
	if verify := bank.Verify(); !verify.Healthy {
		t.Fatalf("legacy protocol install must verify healthy: %v", verify.Problems)
	}
}

func TestLoadV1OptionsAcceptAliases(t *testing.T) {
	command := Command{
		Op:              "load_v1",
		RequestID:       "req",
		OnConflict:      "skip",
		JobID:           "job-id",
		ChunkSize:       7,
		FaultAfterBatch: 2,
		PerKey:          map[string]string{"k": "skip"},
	}
	options := LoadV1OptionsFromCommand(command)
	if options.ConflictPolicy != "skip" {
		t.Fatalf("alias policy not mapped: %q", options.ConflictPolicy)
	}
	if options.ImportID != "job-id" || options.BatchSize != 7 || options.FaultBatch != 2 {
		t.Fatalf("aliases not mapped: %#v", options)
	}
	if options.KeyPolicies["k"] != "skip" {
		t.Fatalf("per-key alias not merged: %#v", options.KeyPolicies)
	}
}
