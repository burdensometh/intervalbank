package tx

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"testing"

	"intervalbank/query"
	"intervalbank/temporal"
	"intervalbank/write"
)

func testCorrection(t *testing.T, key string, from, to int64, value string) write.Correction {
	t.Helper()
	correction, err := write.NewCorrection(key, from, temporal.Finite(to), json.RawMessage(value), "test")
	if err != nil {
		t.Fatal(err)
	}
	return correction
}

func TestRecoveryIgnoresPreparedAndAppliesCommitMarker(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	db, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Commit(GroupRequest{RequestID: "prepare-only", RecordedAt: 10, Corrections: []write.Correction{testCorrection(t, "a", 0, 10, `1`)}, Fault: FaultAfterPrepare})
	if err == nil {
		t.Fatalf("expected injected prepare interruption")
	}
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 0 || len(reopened.state.Rows) != 0 {
		t.Fatalf("prepare-only frame became visible: %#v", reopened.state)
	}
	_, err = reopened.Commit(GroupRequest{RequestID: "committed", RecordedAt: 20, Corrections: []write.Correction{testCorrection(t, "a", 0, 10, `2`)}, Fault: FaultAfterCommitMarker})
	if err == nil {
		t.Fatalf("expected injected post-commit interruption")
	}
	reopened, err = Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 1 {
		t.Fatalf("commit marker was not recovered: %d", reopened.state.Sequence)
	}
	result, err := query.Point(reopened.Snapshot(), "a", 5, 20)
	if err != nil || !result.Found || result.Row.Value.String() != `2` {
		t.Fatalf("unexpected recovered result %#v, %v", result, err)
	}
}

func TestGroupCommitAndIdempotentReplay(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	request := GroupRequest{RequestID: "group", RecordedAt: 10, Corrections: []write.Correction{
		testCorrection(t, "a", 0, 10, `1`), testCorrection(t, "b", 0, 10, `2`),
	}}
	first, err := db.Commit(request)
	if err != nil {
		t.Fatal(err)
	}
	second, err := db.Commit(request)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Replayed || second.Transaction != first.Transaction || db.state.Sequence != 1 {
		t.Fatalf("idempotent replay changed transaction: %#v %#v", first, second)
	}
	changed := request
	changed.Corrections = []write.Correction{testCorrection(t, "a", 0, 10, `3`)}
	if _, err := db.Commit(changed); err == nil {
		t.Fatalf("request identity reuse with new input must fail")
	}
}

func TestCheckpointThenJournalTail(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	db, _ := Open(directory)
	if _, err := db.Commit(GroupRequest{RequestID: "one", RecordedAt: 10, Corrections: []write.Correction{testCorrection(t, "a", 0, 10, `1`)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "two", RecordedAt: 20, Corrections: []write.Correction{testCorrection(t, "b", 0, 10, `2`)}}); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.state.Sequence != 2 || len(reopened.state.Rows) != 2 {
		t.Fatalf("checkpoint tail recovery failed: seq=%d rows=%d", reopened.state.Sequence, len(reopened.state.Rows))
	}
}

func TestLegacyJournalV1Replay(t *testing.T) {
	records := []LegacyJournalRecord{
		{Format: LegacyJournalV1, Sequence: 1, RequestID: "old-1", RecordedAt: 10, Corrections: []LegacyJournalCorrection{{Key: "a", ValidFrom: 0, ValidThrough: 9, Value: json.RawMessage(`1`)}}},
		{Format: LegacyJournalV1, Sequence: 2, RequestID: "old-2", RecordedAt: 20, Corrections: []LegacyJournalCorrection{{Key: "a", ValidFrom: 2, ValidThrough: 3, Value: json.RawMessage(`2`)}}},
	}
	var encoded bytes.Buffer
	if err := EncodeLegacyJournalV1(&encoded, records); err != nil {
		t.Fatal(err)
	}
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReplayLegacyJournalV1(&encoded, db); err != nil {
		t.Fatal(err)
	}
	before, _ := query.Point(db.Snapshot(), "a", 2, 15)
	after, _ := query.Point(db.Snapshot(), "a", 2, 25)
	if before.Row.Value.String() != `1` || after.Row.Value.String() != `2` {
		t.Fatalf("legacy journal views before=%#v after=%#v", before, after)
	}
}
