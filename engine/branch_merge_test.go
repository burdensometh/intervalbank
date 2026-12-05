package engine

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"intervalbank/tx"
	"intervalbank/write"
)

func TestBranchMergeProtocolEndToEnd(t *testing.T) {
	bank, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	run := func(line string) Response {
		t.Helper()
		var response Response
		if err := json.Unmarshal(executeLine(t, bank, line), &response); err != nil {
			t.Fatal(err)
		}
		return response
	}

	// Shared base: k=[0,100)=1.
	if resp := run(`{"op":"correct","request_id":"seed","recorded_at":10,"corrections":[{"key":"k","valid_from":0,"valid_to":100,"value":1}]}`); !resp.OK {
		t.Fatalf("seed failed: %s", resp.Error)
	}
	if resp := run(`{"op":"branch","branch_name":"base"}`); !resp.OK {
		t.Fatalf("base branch failed: %s", resp.Error)
	}

	// The engine itself is the receiving trunk. Build two detached engines to
	// act as the left and right descendants, then import their snapshots.
	left := detachedEngine(t)
	right := detachedEngine(t)
	if _, err := left.Correct(tx.GroupRequest{RequestID: "l", RecordedAt: 20, Corrections: []write.Correction{corr(t, "k", 0, 60, `10`)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := right.Correct(tx.GroupRequest{RequestID: "r", RecordedAt: 21, Corrections: []write.Correction{corr(t, "k", 40, 100, `20`)}}); err != nil {
		t.Fatal(err)
	}
	leftSnap, err := left.database.Branch("left")
	if err != nil {
		t.Fatal(err)
	}
	rightSnap, err := right.database.Branch("right")
	if err != nil {
		t.Fatal(err)
	}
	if err := bank.branches.Put(leftSnap); err != nil {
		t.Fatal(err)
	}
	if err := bank.branches.Put(rightSnap); err != nil {
		t.Fatal(err)
	}
	if resp := run(`{"op":"branches"}`); !resp.OK || !strings.Contains(string(mustJSON(t, resp.Result)), "left") {
		t.Fatalf("branch listing wrong: %#v", resp)
	}

	// Planning reports one atomic overlap and the disjoint auto segments.
	planResp := run(`{"op":"plan_merge","base_name":"base","left_name":"left","right_name":"right"}`)
	if !planResp.OK {
		t.Fatalf("plan_merge failed: %s", planResp.Error)
	}
	planBytes := mustJSON(t, planResp.Result)
	var plan tx.MergePlan
	if err := json.Unmarshal(planBytes, &plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Conflicts) != 1 || plan.Conflicts[0].Valid.From != 40 || plan.Conflicts[0].Valid.To.Value != 60 {
		t.Fatalf("plan conflict wrong: %#v", plan.Conflicts)
	}

	// Committing without adjudicating the conflict fails and changes nothing.
	statsBeforeBlocked := run(`{"op":"stats"}`)
	blocked := run(`{"op":"merge","request_id":"blocked","recorded_at":30,"base_name":"base","left_name":"left","right_name":"right"}`)
	if blocked.OK {
		t.Fatal("unadjudicated merge was accepted")
	}
	statsAfterBlocked := run(`{"op":"stats"}`)
	var blockedBefore, blockedAfter map[string]any
	json.Unmarshal(mustJSON(t, statsBeforeBlocked.Result), &blockedBefore)
	json.Unmarshal(mustJSON(t, statsAfterBlocked.Result), &blockedAfter)
	if blockedBefore["sequence"] != blockedAfter["sequence"] {
		t.Fatalf("blocked merge advanced sequence: %v vs %v", blockedBefore["sequence"], blockedAfter["sequence"])
	}

	// Adjudicate left for the overlap through the wire protocol.
	conflictID := plan.Conflicts[0].ID
	mergeLine := `{"op":"merge","request_id":"merged","recorded_at":30,"base_name":"base","left_name":"left","right_name":"right","resolutions":[{"conflict_id":"` + conflictID + `","side":"left"}]}`
	merged := run(mergeLine)
	if !merged.OK {
		t.Fatalf("adjudicated merge failed: %s", merged.Error)
	}
	var outcome tx.MergeResult
	if err := json.Unmarshal(mustJSON(t, merged.Result), &outcome); err != nil {
		t.Fatal(err)
	}
	if outcome.Result.RecordedAt != 30 || outcome.Result.AuditRoot == "" {
		t.Fatalf("merge receipt wrong: %#v", outcome.Result)
	}

	// Replaying the exact merge command returns the same receipt, no new commit.
	statsBeforeReplay := run(`{"op":"stats"}`)
	replay := run(mergeLine)
	if !replay.OK {
		t.Fatalf("replay failed: %s", replay.Error)
	}
	var replayed tx.MergeResult
	if err := json.Unmarshal(mustJSON(t, replay.Result), &replayed); err != nil {
		t.Fatal(err)
	}
	if !replayed.Result.Replayed || replayed.Result.Transaction != outcome.Result.Transaction {
		t.Fatalf("replay identity wrong: %#v", replayed.Result)
	}
	statsAfterReplay := run(`{"op":"stats"}`)
	var beforeSeq, afterSeq map[string]any
	json.Unmarshal(mustJSON(t, statsBeforeReplay.Result), &beforeSeq)
	json.Unmarshal(mustJSON(t, statsAfterReplay.Result), &afterSeq)
	if beforeSeq["sequence"] != afterSeq["sequence"] {
		t.Fatalf("replay advanced sequence: %v vs %v", beforeSeq["sequence"], afterSeq["sequence"])
	}

	// The merged projection follows the adjudicated winner, and verification
	// across the index and exhaustive paths stays healthy.
	q1 := run(`{"op":"query","key":"k","valid_at":10,"recorded_at":31}`)
	q2 := run(`{"op":"query","key":"k","valid_at":50,"recorded_at":31}`)
	if valueOf(t, q1) != float64(10) || valueOf(t, q2) != float64(10) {
		t.Fatalf("adjudicated projection wrong: %#v %#v", q1, q2)
	}
	verify := run(`{"op":"verify"}`)
	var report VerifyReport
	if err := json.Unmarshal(mustJSON(t, verify.Result), &report); err != nil || !report.Healthy {
		t.Fatalf("post-merge verify failed: %#v %s", report, verify.Error)
	}
}

func executeLine(t *testing.T, bank *Engine, line string) []byte {
	t.Helper()
	var output bytes.Buffer
	if err := Serve(bank, strings.NewReader(line+"\n"), &output); err != nil {
		t.Fatal(err)
	}
	return output.Bytes()
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func valueOf(t *testing.T, resp Response) any {
	t.Helper()
	var wrapper struct {
		Row struct {
			Value any `json:"value"`
		} `json:"row"`
	}
	if err := json.Unmarshal(mustJSON(t, resp.Result), &wrapper); err != nil {
		t.Fatal(err)
	}
	return wrapper.Row.Value
}

func detachedEngine(t *testing.T) *Engine {
	t.Helper()
	bank, err := Open(filepath.Join(t.TempDir(), "detached"))
	if err != nil {
		t.Fatal(err)
	}
	return bank
}
