package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"intervalbank/tx"
	"intervalbank/write"
)

// TestProtocolV2ExportMigrateRestore drives the new v2 operations through the
// same JSON-lines protocol used by the shipped executable.
func TestProtocolV2ExportMigrateRestore(t *testing.T) {
	bankDir := filepath.Join(t.TempDir(), "bank")
	bank, err := Open(bankDir)
	if err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	v1Path := filepath.Join(work, "generation-v1.json")
	bundle := filepath.Join(work, "v2-bundle")
	migrated := filepath.Join(work, "migrated-bundle")
	restored := filepath.Join(work, "restored-db")

	rebateTo := int64(40)
	var script strings.Builder
	script.WriteString(`{"op":"correct","request_id":"p1","recorded_at":100,"corrections":[{"key":"price/A","valid_from":0,"valid_to":100,"value":{"currency":"USD","amount":10},"reason":"seed"}]}` + "\n")
	script.WriteString(`{"op":"correct","request_id":"p2","recorded_at":200,"corrections":[{"key":"price/A","valid_from":20,"valid_to":40,"value":{"currency":"USD","amount":8},"reason":"rebate"}]}` + "\n")
	fmt.Fprintf(&script, `{"op":"export","path":%q}`+"\n", v1Path)
	fmt.Fprintf(&script, `{"op":"export_v2","path":%q}`+"\n", bundle)
	fmt.Fprintf(&script, `{"op":"verify_v2","path":%q}`+"\n", bundle)
	fmt.Fprintf(&script, `{"op":"migrate_v1_to_v2","path":%q,"target":%q}`+"\n", v1Path, migrated)
	fmt.Fprintf(&script, `{"op":"verify_v2","path":%q}`+"\n", migrated)
	fmt.Fprintf(&script, `{"op":"restore_v2","path":%q,"target":%q}`+"\n", bundle, restored)
	script.WriteString(`{"op":"catalog"}` + "\n")

	var output bytes.Buffer
	if err := Serve(bank, strings.NewReader(script.String()), &output); err != nil {
		t.Fatal(err)
	}
	responses := decodeV2ProtocolResponses(t, &output)
	if len(responses) != 9 {
		t.Fatalf("expected 9 responses, got %d: %+v", len(responses), responses)
	}
	for idx, response := range responses {
		if !response.OK {
			t.Fatalf("response %d failed: %s", idx, response.Error)
		}
	}
	verifyReport, ok := responses[4].Result.(map[string]any)
	if !ok || verifyReport["healthy"] != true || verifyReport["generation"] != float64(1) || verifyReport["chunks_verified"].(float64) == 0 {
		t.Fatalf("unexpected verify_v2 result: %#v", responses[4].Result)
	}
	migrateReport, ok := responses[5].Result.(map[string]any)
	if !ok || migrateReport["generation"] != float64(1) || migrateReport["audit_root"] == "" {
		t.Fatalf("unexpected migrate result: %#v", responses[5].Result)
	}
	restoreReport, ok := responses[7].Result.(map[string]any)
	if !ok || restoreReport["healthy"] != true || restoreReport["sequence"] != float64(2) {
		t.Fatalf("unexpected restore result: %#v", responses[7].Result)
	}

	// The restored database is independently openable and answers the
	// retroactive view exactly like the source bank.
	restoredBank, err := Open(restored)
	if err != nil {
		t.Fatalf("open restored database: %v", err)
	}
	got, err := restoredBank.Query("price/A", 30, 250)
	if err != nil || got.Row == nil || got.Row.Value.String() != `{"amount":8,"currency":"USD"}` {
		t.Fatalf("restored query wrong: %#v err=%v", got, err)
	}
	source, err := bank.Query("price/A", 30, 250)
	if err != nil || source.Row.Value.String() != got.Row.Value.String() {
		t.Fatalf("source query changed: %#v err=%v", source, err)
	}
	if report := restoredBank.Verify(); !report.Healthy {
		t.Fatalf("restored bank verify unhealthy: %#v", report.Problems)
	}

	// Re-committing the exact p2 canonical operation returns the original
	// receipt with replayed=true through the restored engine.
	rebate, err := MakeCorrection("price/A", 20, &rebateTo, []byte(`{"currency":"USD","amount":8}`), false, "rebate", nil)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := restoredBank.Correct(tx.GroupRequest{
		RequestID: "p2", RecordedAt: 200, Corrections: []write.Correction{rebate},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !replay.Replayed || replay.RequestID != "p2" || replay.AuditRoot != got.AuditRoot {
		t.Fatalf("expected p2 replay matching restored audit root, got %#v", replay)
	}

	// Tampering with the bundle is reported as a protocol error (rejection
	// before restore) rather than silently accepted.
	chunkFile := firstV2ChunkFile(t, bundle)
	if err := os.Remove(chunkFile); err != nil {
		t.Fatal(err)
	}
	var tamperedOutput bytes.Buffer
	tamperScript := fmt.Sprintf(`{"op":"verify_v2","path":%q}`+"\n", bundle)
	if err := Serve(bank, strings.NewReader(tamperScript), &tamperedOutput); err != nil {
		t.Fatal(err)
	}
	tamperedResponses := decodeV2ProtocolResponses(t, &tamperedOutput)
	if len(tamperedResponses) != 1 || tamperedResponses[0].OK {
		t.Fatalf("tampered bundle verification must fail: %+v", tamperedResponses)
	}
	if !strings.Contains(tamperedResponses[0].Error, "missing") {
		t.Fatalf("expected missing-block error, got %q", tamperedResponses[0].Error)
	}
}

func decodeV2ProtocolResponses(t *testing.T, output *bytes.Buffer) []Response {
	t.Helper()
	decoder := json.NewDecoder(output)
	var responses []Response
	for {
		var response Response
		if err := decoder.Decode(&response); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatalf("decode response: %v", err)
		}
		responses = append(responses, response)
	}
	return responses
}

func firstV2ChunkFile(t *testing.T, bundle string) string {
	t.Helper()
	chunksDir := filepath.Join(bundle, "chunks")
	shards, err := os.ReadDir(chunksDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, shard := range shards {
		if !shard.IsDir() {
			continue
		}
		entries, err := os.ReadDir(filepath.Join(chunksDir, shard.Name()))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
				return filepath.Join(chunksDir, shard.Name(), entry.Name())
			}
		}
	}
	t.Fatal("no chunk file found")
	return ""
}
