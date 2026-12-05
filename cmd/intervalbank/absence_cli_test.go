package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// TestCLIAbsenceSubcommands exercises the two standalone entry points that
// support the export-then-offline-verify workflow without the JSON-lines
// server or a live database handle.
func TestCLIAbsenceSubcommands(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "bank")
	proofPath := filepath.Join(t.TempDir(), "ghost-proof.json")

	// export-absence against a freshly opened (empty) bank produces a
	// never-written proof sealed to the genesis generation.
	if code := runExportAbsence([]string{
		"-data", dataDir, "-key", "ghost",
		"-valid-at", "5", "-recorded-at", "10", "-out", proofPath,
	}); code != 0 {
		t.Fatalf("runExportAbsence exit code = %d, want 0", code)
	}
	info, err := os.Stat(proofPath)
	if err != nil {
		t.Fatalf("proof file not written: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("proof file is empty")
	}

	// Capture the JSON response emitted by verify-absence.
	originalStdout := os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = writer
	code := runVerifyAbsence([]string{proofPath})
	_ = writer.Close()
	os.Stdout = originalStdout
	output, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("runVerifyAbsence exit code = %d, stdout=%s", code, output)
	}
	var response cliResponse
	if err := json.Unmarshal(output, &response); err != nil {
		t.Fatalf("decode CLI response %q: %v", output, err)
	}
	if !response.OK {
		t.Fatalf("CLI verification reported failure: %+v", response.Error)
	}
	result, ok := response.Result.(map[string]any)
	if !ok || result["kind"] != "never_written" {
		t.Fatalf("unexpected CLI result: %#v", response.Result)
	}

	// A missing proof file is a verification failure (exit 1) with a JSON error.
	if code := runVerifyAbsence([]string{filepath.Join(t.TempDir(), "missing.json")}); code != 1 {
		t.Fatalf("missing proof exit code = %d, want 1", code)
	}

	// Missing arguments are usage errors (exit 2).
	if code := runVerifyAbsence(nil); code != 2 {
		t.Fatalf("verify without path exit code = %d, want 2", code)
	}
	if code := runExportAbsence([]string{"-key", "k"}); code != 2 {
		t.Fatalf("export without -out exit code = %d, want 2", code)
	}
}
