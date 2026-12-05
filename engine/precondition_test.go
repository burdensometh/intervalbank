package engine

import (
	"bytes"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"intervalbank/tx"
	"intervalbank/write"
)

func guardedCorr(t *testing.T, key string, from, to int64, value string, precondition write.Precondition) write.Correction {
	t.Helper()
	correction := corr(t, key, from, to, value)
	correction.Precondition = precondition
	return correction
}

func TestProtocolPreconditionConflictAndReplay(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "seed", RecordedAt: 100, Corrections: []write.Correction{
		corr(t, "price", 0, 100, `10`),
	}}); err != nil {
		t.Fatal(err)
	}
	history := bank.History("price")
	var currentID string
	for _, row := range history {
		if row.Current() {
			currentID = row.ID
		}
	}
	if currentID == "" {
		t.Fatal("seed produced no current row")
	}

	input := strings.NewReader(strings.Join([]string{
		// Stale identity: the whole guarded group is rejected with the key.
		`{"op":"correct","request_id":"stale-guard","recorded_at":200,"corrections":[` +
			`{"key":"price","valid_from":0,"valid_to":50,"value":7,"precondition":{"expected_row_id":"does-not-exist"}}]}`,
		// Absence guard against a key that already has a current row.
		`{"op":"correct","request_id":"missing-guard","recorded_at":210,"corrections":[` +
			`{"key":"price","valid_from":0,"valid_to":50,"value":7,"precondition":{"expect_missing":true}}]}`,
		// Both expectations at once is a malformed request.
		`{"op":"correct","request_id":"bad-guard","recorded_at":220,"corrections":[` +
			`{"key":"new","valid_from":0,"valid_to":50,"value":1,"precondition":{"expected_row_id":"x","expect_missing":true}}]}`,
		// A satisfied identity guard commits.
		`{"op":"correct","request_id":"good-guard","recorded_at":230,"corrections":[` +
			`{"key":"price","valid_from":0,"valid_to":50,"value":7,"precondition":{"expected_row_id":"` + currentID + `"}}]}`,
		// Replaying the committed request returns its original receipt.
		`{"op":"correct","request_id":"good-guard","recorded_at":230,"corrections":[` +
			`{"key":"price","valid_from":0,"valid_to":50,"value":7,"precondition":{"expected_row_id":"` + currentID + `"}}]}`,
		"",
	}, "\n"))
	var output bytes.Buffer
	if err := Serve(bank, input, &output); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(&output)
	var responses []Response
	for {
		var response Response
		if err := decoder.Decode(&response); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatal(err)
		}
		responses = append(responses, response)
	}
	if len(responses) != 5 {
		t.Fatalf("expected five responses, got %d: %#v", len(responses), responses)
	}
	if responses[0].OK || !strings.Contains(responses[0].Error, `precondition conflict on key "price"`) {
		t.Fatalf("stale guard response wrong: %#v", responses[0])
	}
	if responses[1].OK || !strings.Contains(responses[1].Error, `expected no current rows`) {
		t.Fatalf("missing guard response wrong: %#v", responses[1])
	}
	if responses[2].OK || !strings.Contains(responses[2].Error, "cannot require both") {
		t.Fatalf("malformed guard response wrong: %#v", responses[2])
	}
	if !responses[3].OK {
		t.Fatalf("satisfied guard must commit: %#v", responses[3])
	}
	if !responses[4].OK {
		t.Fatalf("replay must succeed: %#v", responses[4])
	}
	var first, replay map[string]any
	rawFirst, _ := json.Marshal(responses[3].Result)
	rawReplay, _ := json.Marshal(responses[4].Result)
	if err := json.Unmarshal(rawFirst, &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rawReplay, &replay); err != nil {
		t.Fatal(err)
	}
	if replay["replayed"] != true || replay["transaction"] != first["transaction"] || replay["audit_root"] != first["audit_root"] {
		t.Fatalf("replay receipt differs from the original: %#v %#v", first, replay)
	}

	// Only the seed and the satisfied guard are durable.
	state := bank.database.DurableState()
	if state.Sequence != 2 || len(state.Requests) != 2 {
		t.Fatalf("rejected guards left durable state behind: seq=%d requests=%d", state.Sequence, len(state.Requests))
	}
}

func TestEmptyPreconditionObjectIsIgnored(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	input := strings.NewReader(
		`{"op":"correct","request_id":"empty-guard","recorded_at":100,"corrections":[` +
			`{"key":"k","valid_from":0,"valid_to":10,"value":1,"precondition":{}}]}` + "\n")
	var output bytes.Buffer
	if err := Serve(bank, input, &output); err != nil {
		t.Fatal(err)
	}
	var response Response
	if err := json.NewDecoder(&output).Decode(&response); err != nil {
		t.Fatal(err)
	}
	if !response.OK {
		t.Fatalf("empty precondition object must behave like no guard: %#v", response)
	}
}

func TestPreconditionGuardedCommitSurvivesReopen(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	bank, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "seed", RecordedAt: 100, Corrections: []write.Correction{
		corr(t, "price", 0, 100, `10`),
	}}); err != nil {
		t.Fatal(err)
	}
	currentID := ""
	for _, row := range bank.History("price") {
		if row.Current() {
			currentID = row.ID
		}
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "guarded", RecordedAt: 200, Corrections: []write.Correction{
		guardedCorr(t, "price", 0, 50, `7`, write.Precondition{ExpectedRowID: currentID}),
		guardedCorr(t, "fresh", 0, 50, `1`, write.Precondition{ExpectMissing: true}),
	}}); err != nil {
		t.Fatal(err)
	}
	if err := bank.Reopen(); err != nil {
		t.Fatal(err)
	}
	if got, err := bank.Query("price", 10, 250); err != nil || got.Row.Value.String() != `7` {
		t.Fatalf("guarded rewrite did not survive reopen: %#v %v", got, err)
	}
	if got, err := bank.Query("fresh", 10, 250); err != nil || got.Row.Value.String() != `1` {
		t.Fatalf("absence-checked insert did not survive reopen: %#v %v", got, err)
	}
}
