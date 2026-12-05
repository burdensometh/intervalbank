package engine

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"intervalbank/query"
	"intervalbank/tx"
	"intervalbank/write"
)

func joinCorrection(t *testing.T, key string, from, to int64, value string, tombstone bool) write.Correction {
	t.Helper()
	end := to
	correction, err := MakeCorrection(key, from, &end, []byte(value), tombstone, "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	return correction
}

func TestProtocolJoinInnerAndLeft(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bank.Correct(tx.GroupRequest{RequestID: "seed", RecordedAt: 100, Corrections: []write.Correction{
		joinCorrection(t, "orders/A", 0, 100, `{"amount":10}`, false),
		joinCorrection(t, "prices/A", 50, 120, `{"currency":"USD"}`, false),
	}}); err != nil {
		t.Fatal(err)
	}
	input := strings.NewReader(strings.Join([]string{
		`{"op":"join","left_key":"orders/A","right_key":"prices/A","valid_at":60,"recorded_at":150,"join":"inner"}`,
		`{"op":"join","left_key":"orders/A","right_key":"prices/A","valid_at":20,"recorded_at":150,"join":"left"}`,
		`{"op":"join_range","left_key":"orders/A","right_key":"prices/A","valid_from":0,"valid_to":130,"recorded_at":150,"join":"left"}`,
	}, "\n") + "\n")
	var output bytes.Buffer
	if err := Serve(bank, input, &output); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(&output)
	var joined, leftJoined, leftRange Response
	if err := decoder.Decode(&joined); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&leftJoined); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&leftRange); err != nil {
		t.Fatal(err)
	}
	if !joined.OK || !leftJoined.OK || !leftRange.OK {
		t.Fatalf("join commands failed: %#v %#v %#v", joined, leftJoined, leftRange)
	}
	var innerOutput query.JoinOutput
	encodeDecode(t, joined.Result, &innerOutput)
	if len(innerOutput.Segments) != 1 || !innerOutput.Segments[0].Matched {
		t.Fatalf("inner point join should match at 60: %#v", innerOutput)
	}
	var leftOutput query.JoinOutput
	encodeDecode(t, leftJoined.Result, &leftOutput)
	if len(leftOutput.Segments) != 1 || leftOutput.Segments[0].Right.Present || !leftOutput.Segments[0].Left.Present {
		t.Fatalf("left point join must keep the unmatched left side: %#v", leftOutput)
	}
	var rangeOutput query.JoinOutput
	encodeDecode(t, leftRange.Result, &rangeOutput)
	if rangeOutput.Evidence.Generation != 1 || rangeOutput.Evidence.SnapshotDigest == "" {
		t.Fatalf("range join must return generation and provenance: %#v", rangeOutput.Evidence)
	}
	if len(rangeOutput.Segments) != 2 {
		// [0,50) left only, [50,100) matched; [100,120) has no left fact.
		t.Fatalf("range left join should emit two left-present pieces: %#v", rangeOutput.Segments)
	}
	if rangeOutput.Segments[0].Right.Present || !rangeOutput.Segments[1].Matched {
		t.Fatalf("range left join semantics incorrect: %#v", rangeOutput.Segments)
	}
}

func TestProtocolJoinRejectsBadSemanticsAndMissingKeys(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{
		`{"op":"join","left_key":"a","right_key":"b","valid_at":0,"recorded_at":1,"join":"outer"}`,
		`{"op":"join","left_key":"","right_key":"b","valid_at":0,"recorded_at":1,"join":"inner"}`,
		`{"op":"join_range","left_key":"a","right_key":"b","valid_from":5,"valid_to":5,"recorded_at":1,"join":"left"}`,
	} {
		if _, err := bank.Execute(decodeCommand(t, line)); err == nil {
			t.Fatalf("expected rejection for %s", line)
		}
	}
}

func encodeDecode(t *testing.T, from any, to any) {
	t.Helper()
	data, err := json.Marshal(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, to); err != nil {
		t.Fatal(err)
	}
}

func decodeCommand(t *testing.T, line string) Command {
	t.Helper()
	var command Command
	if err := json.Unmarshal([]byte(line), &command); err != nil {
		t.Fatal(err)
	}
	return command
}
