package engine_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"intervalbank/engine"
	"intervalbank/temporal"
)

type kmigProtoResponse struct {
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result"`
	Error  string          `json:"error,omitempty"`
}

func kmigServeCommands(t *testing.T, bank *engine.Engine, commands []engine.Command) []kmigProtoResponse {
	t.Helper()
	var input bytes.Buffer
	for _, command := range commands {
		line, err := json.Marshal(command)
		if err != nil {
			t.Fatal(err)
		}
		input.Write(line)
		input.WriteByte('\n')
	}
	var output bytes.Buffer
	if err := engine.Serve(bank, &input, &output); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	decoder := json.NewDecoder(&output)
	var responses []kmigProtoResponse
	for {
		var response kmigProtoResponse
		if err := decoder.Decode(&response); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("decode response: %v", err)
		}
		responses = append(responses, response)
	}
	return responses
}

func kmigDecodeResult[T any](t *testing.T, response kmigProtoResponse) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(response.Result, &value); err != nil {
		t.Fatalf("decode result %s: %v", string(response.Result), err)
	}
	return value
}

type kmigQueryRow struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

type kmigQueryResult struct {
	Found bool          `json:"found"`
	Row   *kmigQueryRow `json:"row,omitempty"`
}

func TestKMigBinarySafeKeysProtocolCheckpointRestart(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	bank, err := engine.Open(directory)
	if err != nil {
		t.Fatal(err)
	}

	// Raw logical keys spanning every tricky byte class.
	rawNUL := temporal.Key{0x00, 0x01, 0x02}
	rawNULA := temporal.Key{0x00, 'a'}
	rawBinary := temporal.Key{0xff, 0xfe, 0x80}
	rawPrefixed := temporal.Key("b64:zone")
	rawPlain := temporal.Key("price/A")
	keys := []temporal.Key{rawNUL, rawNULA, rawBinary, rawPrefixed, rawPlain}
	encoded := make([]string, len(keys))
	for idx, key := range keys {
		encoded[idx] = key.Encode()
	}

	var commands []engine.Command
	for idx, key := range encoded {
		commands = append(commands, engine.Command{
			Op:         "correct",
			RequestID:  "kmig-bin-seed-" + string(rune('a'+idx)),
			RecordedAt: int64(10 + idx*10),
			Corrections: []engine.WireCorrection{{
				Key:       key,
				ValidFrom: 0,
				ValidTo:   kmigPtr(100),
				Value:     json.RawMessage(fmt.Sprintf(`{"index":%d}`, idx)),
				Reason:    "binary-key seed",
			}},
		})
	}
	// A query expressed with raw NUL bytes through a JSON escape must
	// canonicalize to the same identity as the b64: form.
	commands = append(commands, engine.Command{
		Op: "query", Key: string(rawNUL), ValidAt: 50, RecordedAt: 1000,
	})
	responses := kmigServeCommands(t, bank, commands)
	if len(responses) != len(commands) {
		t.Fatalf("expected %d responses, got %d", len(commands), len(responses))
	}
	for idx, response := range responses {
		if idx < len(encoded) && !response.OK {
			t.Fatalf("correct %d failed: %s", idx, response.Error)
		}
	}
	rawQueryResponse := responses[len(encoded)]
	if !rawQueryResponse.OK {
		t.Fatalf("raw-NUL query failed: %s", rawQueryResponse.Error)
	}
	rawQuery := kmigDecodeResult[kmigQueryResult](t, rawQueryResponse)
	if !rawQuery.Found || rawQuery.Row == nil || rawQuery.Row.Key != encoded[0] {
		t.Fatalf("raw NUL query resolved to %#v", rawQuery)
	}

	// Every encoded key is queryable through the protocol and returns its
	// canonical key verbatim in the row payload.
	for idx, key := range encoded {
		responses := kmigServeCommands(t, bank, []engine.Command{{Op: "query", Key: key, ValidAt: 50, RecordedAt: 1000}})
		if len(responses) != 1 || !responses[0].OK {
			t.Fatalf("query key %d (%q) failed: %+v", idx, key, responses)
		}
		result := kmigDecodeResult[kmigQueryResult](t, responses[0])
		if !result.Found || result.Row == nil {
			t.Fatalf("key %d not found: %s", idx, responses[0].Result)
		}
		if result.Row.Key != key {
			t.Fatalf("row key %q is not canonical %q", result.Row.Key, key)
		}
	}

	// stats lists keys in raw-byte order even though their wire forms are
	// ASCII b64 strings whose own lexical order differs.
	statsResponses := kmigServeCommands(t, bank, []engine.Command{{Op: "stats"}})
	stats := kmigDecodeResult[struct {
		Keys []string `json:"keys"`
	}](t, statsResponses[0])
	expectedOrder := append([]temporal.Key(nil), keys...)
	kmigSortRaw(expectedOrder)
	expectedEncoded := make([]string, len(expectedOrder))
	for idx, key := range expectedOrder {
		expectedEncoded[idx] = key.Encode()
	}
	if kmigJoin(stats.Keys) != kmigJoin(expectedEncoded) {
		t.Fatalf("stats key order = %v want raw order %v", stats.Keys, expectedEncoded)
	}

	// Prefix filtering by raw bytes through the protocol.
	prefixNUL := temporal.Key{0x00}.Encode()
	prefixResponses := kmigServeCommands(t, bank, []engine.Command{{Op: "keys", Prefix: prefixNUL}})
	prefixed := kmigDecodeResult[[]string](t, prefixResponses[0])
	// Raw order: {0x00,0x01,...} precedes {0x00,'a'} because 0x01 < 0x61.
	wantNUL := []string{rawNUL.Encode(), rawNULA.Encode()}
	if kmigJoin(prefixed) != kmigJoin(wantNUL) {
		t.Fatalf("NUL prefix keys = %v want %v", prefixed, wantNUL)
	}

	// The literal raw prefix "b64:" selects only the key whose bytes begin
	// with those four characters (stored double-encoded).
	prefixB64 := temporal.Key([]byte("b64:")).Encode()
	prefixResponses = kmigServeCommands(t, bank, []engine.Command{{Op: "keys", Prefix: prefixB64}})
	prefixed = kmigDecodeResult[[]string](t, prefixResponses[0])
	if len(prefixed) != 1 || prefixed[0] != rawPrefixed.Encode() {
		t.Fatalf("b64: prefix keys = %v want [%s]", prefixed, rawPrefixed.Encode())
	}

	// A malformed b64 key is a per-command error and does not stop the session.
	bad := kmigServeCommands(t, bank, []engine.Command{
		{Op: "query", Key: "b64:!!!not-base64", ValidAt: 1, RecordedAt: 2},
		{Op: "stats"},
	})
	if bad[0].OK {
		t.Fatalf("malformed b64 key should be rejected")
	}
	if !bad[1].OK {
		t.Fatalf("session did not continue after bad key: %s", bad[1].Error)
	}

	// Full verification stays healthy with binary keys.
	verifyResponses := kmigServeCommands(t, bank, []engine.Command{{Op: "verify"}})
	report := kmigDecodeResult[struct {
		Healthy  bool     `json:"healthy"`
		Problems []string `json:"problems"`
	}](t, verifyResponses[0])
	if !report.Healthy {
		t.Fatalf("verify unhealthy: %v", report.Problems)
	}

	// Checkpoint via protocol, then reopen in-process and via a fresh Engine
	// over the same directory (real process restart equivalent).
	if responses := kmigServeCommands(t, bank, []engine.Command{{Op: "checkpoint"}}); !responses[0].OK {
		t.Fatalf("checkpoint failed: %s", responses[0].Error)
	}
	if responses := kmigServeCommands(t, bank, []engine.Command{{Op: "reopen"}}); !responses[0].OK {
		t.Fatalf("reopen failed: %s", responses[0].Error)
	}
	for idx, key := range encoded {
		result, err := bank.Query(key, 50, 1000)
		if err != nil || !result.Found || result.Row.Key != key {
			t.Fatalf("after reopen key %d unresolved: %#v err=%v", idx, result, err)
		}
	}
	restarted, err := engine.Open(directory)
	if err != nil {
		t.Fatalf("restart Open: %v", err)
	}
	for idx, key := range encoded {
		result, err := restarted.Query(key, 50, 1000)
		if err != nil || !result.Found || result.Row.Key != key {
			t.Fatalf("after restart key %d unresolved: %#v err=%v", idx, result, err)
		}
	}
	if report := restarted.Verify(); !report.Healthy {
		t.Fatalf("restarted verify unhealthy: %#v", report.Problems)
	}
}

func TestKMigBinarySafeKeysLegacyV1Import(t *testing.T) {
	fixture := filepath.Join(t.TempDir(), "legacy-binary.json")
	rows := []temporal.LegacyRow{
		{Key: "legacy\x00nul", ValidFrom: 0, ValidThrough: 99, RecordedAt: 100, Value: json.RawMessage(`"nul-key"`), Reason: "legacy-nul"},
		{Key: "b64:legacy", ValidFrom: 0, ValidThrough: math.MaxInt64, RecordedAt: 100, Value: json.RawMessage(`"b64-prefix"`), Reason: "legacy-b64-prefix"},
		{Key: "legacy/plain", ValidFrom: 0, ValidThrough: 50, RecordedAt: 101, Value: json.RawMessage(`"plain"`), Reason: "legacy-plain"},
	}
	file, err := os.Create(fixture)
	if err != nil {
		t.Fatal(err)
	}
	if err := temporal.EncodeLegacyV1(file, rows); err != nil {
		file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	directory := filepath.Join(t.TempDir(), "legacy-bank")
	bank, err := engine.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	responses := kmigServeCommands(t, bank, []engine.Command{{
		Op: "load_v1", Path: fixture, RequestID: "kmig-legacy-binary-import",
	}})
	if len(responses) != 1 || !responses[0].OK {
		t.Fatalf("load_v1 failed: %+v", responses)
	}

	expectations := []struct {
		raw   string
		value string
	}{
		{"legacy\x00nul", `"nul-key"`},
		{"b64:legacy", `"b64-prefix"`},
		{"legacy/plain", `"plain"`},
	}
	for _, expectation := range expectations {
		canonical := temporal.LegacyCanonicalKey(expectation.raw)
		result, err := bank.Query(canonical, 50, 200)
		if err != nil {
			t.Fatalf("query imported legacy key %q: %v", expectation.raw, err)
		}
		if !result.Found || result.Row == nil || result.Row.Value.String() != expectation.value {
			t.Fatalf("legacy key %q view = %#v", expectation.raw, result)
		}
		// The same logical key must be found through the exhaustive reference
		// path and the audit change stream.
		reference, err := bank.QueryReference(canonical, 50, 200)
		if err != nil || !reference.Found {
			t.Fatalf("reference query for legacy key %q: %#v err=%v", expectation.raw, reference, err)
		}
		changes := bank.Changes(canonical)
		encodedChanges, _ := json.Marshal(changes)
		if !bytes.Contains(encodedChanges, []byte(canonical)) {
			t.Fatalf("audit changes for %q do not reference canonical key %s: %s", expectation.raw, canonical, encodedChanges)
		}
	}
	if report := bank.Verify(); !report.Healthy {
		t.Fatalf("legacy import verify unhealthy: %#v", report.Problems)
	}

	// Checkpoint and restart preserve the imported identities.
	if _, err := bank.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	restarted, err := engine.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	for _, expectation := range expectations {
		canonical := temporal.LegacyCanonicalKey(expectation.raw)
		result, err := restarted.Query(canonical, 50, 200)
		if err != nil || !result.Found || result.Row.Value.String() != expectation.value {
			t.Fatalf("after restart legacy key %q unresolved: %#v err=%v", expectation.raw, result, err)
		}
	}
	if report := restarted.Verify(); !report.Healthy {
		t.Fatalf("restarted legacy verify unhealthy: %#v", report.Problems)
	}
}

func kmigPtr(value int64) *int64 { return &value }

func kmigSortRaw(keys []temporal.Key) {
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j-1].Compare(keys[j]) > 0; j-- {
			keys[j-1], keys[j] = keys[j], keys[j-1]
		}
	}
}

func kmigJoin(values []string) string {
	var buffer bytes.Buffer
	for idx, value := range values {
		if idx > 0 {
			buffer.WriteByte('|')
		}
		buffer.WriteString(value)
	}
	return buffer.String()
}
