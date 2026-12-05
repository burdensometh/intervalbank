package tx

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"intervalbank/query"
	"intervalbank/temporal"
	"intervalbank/write"
)

func ibLegacyFixtureRows() []temporal.LegacyRow {
	return []temporal.LegacyRow{
		{Key: "price/A", ValidFrom: 0, ValidThrough: 9, RecordedAt: 100, Value: json.RawMessage(`{"currency":"USD","amount":10}`), Reason: "legacy-seed"},
		{Key: "price/A", ValidFrom: 10, ValidThrough: math.MaxInt64, RecordedAt: 100, Value: json.RawMessage(`{"currency":"USD","amount":12}`), Reason: "legacy-open-end"},
		{Key: "status/B", ValidFrom: -5, ValidThrough: 5, RecordedAt: 101, Value: json.RawMessage(`"active"`), Reason: "legacy-inclusive-end"},
	}
}

// ibBigLegacyRows builds nine deterministic rows across five keys with pairwise
// disjoint valid intervals inside each key.
func ibBigLegacyRows() []temporal.LegacyRow {
	rows := make([]temporal.LegacyRow, 0, 9)
	for k := 0; k < 4; k++ {
		key := fmt.Sprintf("legacy/K%d", k)
		rows = append(rows,
			temporal.LegacyRow{Key: key, ValidFrom: 0, ValidThrough: 99, RecordedAt: int64(50 + k*10), Value: json.RawMessage(fmt.Sprintf(`{"k":%d,"j":0}`, k)), Reason: "gen"},
			temporal.LegacyRow{Key: key, ValidFrom: 100, ValidThrough: math.MaxInt64, RecordedAt: int64(60 + k*10), Value: json.RawMessage(fmt.Sprintf(`{"k":%d,"j":1}`, k)), Reason: "gen"},
		)
	}
	rows = append(rows, temporal.LegacyRow{Key: "legacy/T", ValidFrom: -10, ValidThrough: -1, RecordedAt: 77, Value: json.RawMessage(`null`), Deleted: true, Reason: "old-deletion"})
	return rows
}

func ibEncodeLegacyFixture(t *testing.T, rows []temporal.LegacyRow) ([]byte, []temporal.Row, string) {
	t.Helper()
	var buffer bytes.Buffer
	if err := temporal.EncodeLegacyV1(&buffer, rows); err != nil {
		t.Fatalf("encode legacy: %v", err)
	}
	data := buffer.Bytes()
	decoded, err := temporal.DecodeLegacyBackfill(bytes.NewReader(data), "test-request")
	if err != nil {
		t.Fatalf("decode legacy backfill: %v", err)
	}
	sum := sha256.Sum256(data)
	return data, decoded, hex.EncodeToString(sum[:])
}

func ibOpenTestDatabase(t *testing.T) *Database {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	return db
}

func ibSeedLive(t *testing.T, db *Database, key string, from, to int64, recordedAt int64, value string) {
	t.Helper()
	_, err := db.Commit(GroupRequest{
		RequestID:   "live-seed",
		RecordedAt:  recordedAt,
		Corrections: []write.Correction{testCorrection(t, key, from, to, value)},
	})
	if err != nil {
		t.Fatalf("seed live commit: %v", err)
	}
}

func ibAssertHealthy(t *testing.T, db *Database) {
	t.Helper()
	validation := ValidateDurableState(db.DurableState())
	if !validation.Healthy {
		t.Fatalf("durable state is not healthy: %v", validation.Problems)
	}
	if err := db.state.Ledger.Validate(); err != nil {
		t.Fatalf("ledger chain broken: %v", err)
	}
}

func TestBackfillPreservesOriginalTimesIntoRunningBank(t *testing.T) {
	db := ibOpenTestDatabase(t)
	ibSeedLive(t, db, "contract/Z", 0, 100, 1000, `"live-z"`)

	_, rows, digest := ibEncodeLegacyFixture(t, ibLegacyFixtureRows())
	report, err := db.BackfillLegacy(BackfillRequest{
		ImportID: "hist-1", RequestID: "hist-1", FileDigest: digest,
		Rows: rows, BatchSize: 2,
	})
	if err != nil {
		t.Fatalf("backfill failed: %v", err)
	}
	if report.Status != "completed" || report.ImportedRows != 3 || report.TotalBatches != 2 {
		t.Fatalf("unexpected report: %#v", report)
	}
	if got := report.Sequences; len(got) != 2 || got[0] != 2 || got[1] != 3 {
		t.Fatalf("expected batch sequences [2 3], got %v", got)
	}
	ibAssertHealthy(t, db)

	snapshot := db.Snapshot()
	checks := []struct {
		key              string
		validAt          int64
		recordedAt       int64
		wantValue        string
		wantRecordedFrom int64
		wantSequence     uint64
	}{
		{"price/A", 5, 100, `{"amount":10,"currency":"USD"}`, 100, 2},
		{"price/A", 15, 100, `{"amount":12,"currency":"USD"}`, 100, 2},
		{"price/A", 5500, 1100, `{"amount":12,"currency":"USD"}`, 100, 2},
		{"status/B", 0, 101, `"active"`, 101, 3},
		{"contract/Z", 50, 1100, `"live-z"`, 1000, 1},
	}
	for _, check := range checks {
		result, err := query.Point(snapshot, check.key, check.validAt, check.recordedAt)
		if err != nil {
			t.Fatalf("query %s@(%d,%d): %v", check.key, check.validAt, check.recordedAt, err)
		}
		if !result.Found || result.Row == nil {
			t.Fatalf("query %s@(%d,%d) not found: %#v", check.key, check.validAt, check.recordedAt, result)
		}
		if result.Row.Value.String() != check.wantValue {
			t.Fatalf("%s@(%d,%d) value=%s want %s", check.key, check.validAt, check.recordedAt, result.Row.Value, check.wantValue)
		}
		if result.Row.Recorded.From != check.wantRecordedFrom {
			t.Fatalf("%s recorded-from=%d want %d", check.key, result.Row.Recorded.From, check.wantRecordedFrom)
		}
		if result.Row.Sequence != check.wantSequence {
			t.Fatalf("%s row sequence=%d want %d", check.key, result.Row.Sequence, check.wantSequence)
		}
	}

	history := db.ibHistoryForTest("price/A")
	if len(history) != 2 {
		t.Fatalf("expected two price/A legacy versions, got %d", len(history))
	}
	for _, row := range history {
		if row.RequestID != "hist-1#batch-000000" || row.Transaction == "" {
			t.Fatalf("backfilled row lacks batch identity: %#v", row)
		}
	}

	// Content-stable identities survive a fresh decode of the same file.
	_, redoded, _ := ibEncodeLegacyFixture(t, ibLegacyFixtureRows())
	if redoded[0].ID != rows[0].ID || redoded[1].ID != rows[1].ID {
		t.Fatalf("legacy row IDs are not content-stable across decodes")
	}
}

func TestBackfillRejectPolicyRejectsWholeImport(t *testing.T) {
	db := ibOpenTestDatabase(t)
	ibSeedLive(t, db, "price/A", 5000, 6000, 1000, `"authoritative"`)

	legacy := []temporal.LegacyRow{
		{Key: "price/A", ValidFrom: 10, ValidThrough: math.MaxInt64, RecordedAt: 100, Value: json.RawMessage(`"legacy-overlap"`)},
		{Key: "clean/K", ValidFrom: 0, ValidThrough: 9, RecordedAt: 50, Value: json.RawMessage(`"clean"`)},
	}
	_, rows, digest := ibEncodeLegacyFixture(t, legacy)

	report, err := db.BackfillLegacy(BackfillRequest{
		ImportID: "reject-job", RequestID: "reject-job", FileDigest: digest, Rows: rows,
	})
	if err == nil {
		t.Fatalf("expected conflict rejection, report=%#v", report)
	}
	var conflictErr *LegacyConflictError
	if !errors.As(err, &conflictErr) {
		t.Fatalf("expected *LegacyConflictError, got %T: %v", err, err)
	}
	if len(conflictErr.Conflicts) == 0 || conflictErr.Runtime {
		t.Fatalf("expected preflight conflicts, got %#v", conflictErr)
	}
	for _, conflict := range conflictErr.Conflicts {
		if conflict.Key != "price/A" || conflict.Kind != "double_time_overlap" {
			t.Fatalf("unexpected conflict: %#v", conflict)
		}
	}
	if report.Status != "rejected" {
		t.Fatalf("report status=%q want rejected", report.Status)
	}

	state := db.DurableState()
	if state.Sequence != 1 || len(state.Rows) != 1 {
		t.Fatalf("rejected import mutated state: seq=%d rows=%d", state.Sequence, len(state.Rows))
	}
	if len(state.LegacyImports) != 0 {
		t.Fatalf("rejected import persisted a job record: %#v", state.LegacyImports)
	}
	if _, ok := state.Requests["reject-job#batch-000000"]; ok {
		t.Fatalf("rejected import registered a batch request")
	}

	result, err := query.Point(db.Snapshot(), "price/A", 5500, 1100)
	if err != nil || !result.Found || result.Row.Value.String() != `"authoritative"` {
		t.Fatalf("existing authority was not preserved: %#v err=%v", result, err)
	}
	missing, err := query.Point(db.Snapshot(), "clean/K", 5, 60)
	if err != nil {
		t.Fatal(err)
	}
	if missing.Found {
		t.Fatalf("clean key must not be imported when the whole batch is rejected")
	}
	journal, err := db.InspectJournal()
	if err != nil {
		t.Fatal(err)
	}
	if journal.CommittedFrames != 1 {
		t.Fatalf("expected only the live committed frame, got %d", journal.CommittedFrames)
	}
}

func TestBackfillSkipKeysPolicyAndExplicitKeyPolicies(t *testing.T) {
	legacy := []temporal.LegacyRow{
		{Key: "price/A", ValidFrom: 10, ValidThrough: math.MaxInt64, RecordedAt: 100, Value: json.RawMessage(`"legacy-overlap"`)},
		{Key: "status/B", ValidFrom: -5, ValidThrough: 5, RecordedAt: 101, Value: json.RawMessage(`"active"`)},
	}

	t.Run("global skip_keys removes conflicting key", func(t *testing.T) {
		db := ibOpenTestDatabase(t)
		ibSeedLive(t, db, "price/A", 5000, 6000, 1000, `"authoritative"`)
		_, rows, digest := ibEncodeLegacyFixture(t, legacy)
		report, err := db.BackfillLegacy(BackfillRequest{
			ImportID: "skip-job", RequestID: "skip-job", FileDigest: digest, Rows: rows,
			Policy: BackfillPolicySkipKeys, BatchSize: 1,
		})
		if err != nil {
			t.Fatalf("skip policy failed: %v", err)
		}
		if report.ImportedRows != 1 || report.SkippedRows != 1 || len(report.SkippedKeys) != 1 {
			t.Fatalf("unexpected skip report: %#v", report)
		}
		if report.SkippedKeys[0].Key != "price/A" || report.SkippedKeys[0].Reason != "conflict" {
			t.Fatalf("unexpected skipped key: %#v", report.SkippedKeys)
		}
		ibAssertHealthy(t, db)
		authority, _ := query.Point(db.Snapshot(), "price/A", 5500, 1100)
		if authority.Row.Value.String() != `"authoritative"` {
			t.Fatalf("existing authority overwritten: %s", authority.Row.Value)
		}
		skippedLegacy, _ := query.Point(db.Snapshot(), "price/A", 15, 100)
		if skippedLegacy.Found {
			t.Fatalf("conflicting key rows must be skipped entirely")
		}
		status, err := query.Point(db.Snapshot(), "status/B", 0, 101)
		if err != nil || !status.Found || status.Row.Recorded.From != 101 {
			t.Fatalf("non-conflicting key not imported with original time: %#v err=%v", status, err)
		}
	})

	t.Run("explicit per-key skip overrides default reject", func(t *testing.T) {
		db := ibOpenTestDatabase(t)
		ibSeedLive(t, db, "price/A", 5000, 6000, 1000, `"authoritative"`)
		_, rows, digest := ibEncodeLegacyFixture(t, legacy)
		report, err := db.BackfillLegacy(BackfillRequest{
			ImportID: "keypol-skip", RequestID: "keypol-skip", FileDigest: digest, Rows: rows,
			KeyPolicies: map[string]string{"price/A": "skip"},
		})
		if err != nil {
			t.Fatalf("explicit key skip should resolve conflict: %v", err)
		}
		if report.ImportedRows != 1 || report.SkippedKeys[0].Reason != "explicit_policy" {
			t.Fatalf("expected explicit-policy skip: %#v", report)
		}
		ibAssertHealthy(t, db)
	})

	t.Run("explicit per-key reject overrides global skip", func(t *testing.T) {
		db := ibOpenTestDatabase(t)
		ibSeedLive(t, db, "price/A", 5000, 6000, 1000, `"authoritative"`)
		_, rows, digest := ibEncodeLegacyFixture(t, legacy)
		_, err := db.BackfillLegacy(BackfillRequest{
			ImportID: "keypol-reject", RequestID: "keypol-reject", FileDigest: digest, Rows: rows,
			Policy: BackfillPolicySkipKeys, KeyPolicies: map[string]string{"price/A": "reject"},
		})
		var conflictErr *LegacyConflictError
		if !errors.As(err, &conflictErr) {
			t.Fatalf("expected per-key reject conflict, got %v", err)
		}
		state := db.DurableState()
		if state.Sequence != 1 || len(state.Rows) != 1 {
			t.Fatalf("per-key reject must leave the database untouched")
		}
	})
}

func TestBackfillResumeAfterCommitMarkerAndPrepare(t *testing.T) {
	for _, fault := range []FaultPoint{FaultAfterCommitMarker, FaultAfterPrepare} {
		t.Run(string(fault), func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "bank")
			db, err := Open(directory)
			if err != nil {
				t.Fatal(err)
			}
			ibSeedLive(t, db, "contract/Z", 0, 100, 1000, `"live-z"`)
			_, rows, digest := ibEncodeLegacyFixture(t, ibBigLegacyRows())
			request := BackfillRequest{
				ImportID: "big-job", RequestID: "big-job", FileDigest: digest,
				Rows: rows, BatchSize: 2, Fault: fault, FaultBatch: 3,
			}
			report, err := db.BackfillLegacy(request)
			if err == nil || !strings.Contains(err.Error(), "injected interruption") {
				t.Fatalf("expected injected interruption, got report=%#v err=%v", report, err)
			}
			if !report.Interrupted {
				t.Fatalf("report should mark interruption: %#v", report)
			}

			reopened, err := Open(directory)
			if err != nil {
				t.Fatalf("reopen after fault: %v", err)
			}
			if fault == FaultAfterCommitMarker {
				// Batches 0,1,2 are durable (the fault sits after batch 2's marker).
				if reopened.state.Sequence != 4 || len(reopened.state.Rows) != 7 {
					t.Fatalf("commit-marker recovery: seq=%d rows=%d", reopened.state.Sequence, len(reopened.state.Rows))
				}
			} else {
				// Batch 2's prepare has no commit marker and must be discarded.
				if reopened.state.Sequence != 3 || len(reopened.state.Rows) != 5 {
					t.Fatalf("prepare-only recovery: seq=%d rows=%d", reopened.state.Sequence, len(reopened.state.Rows))
				}
			}

			resume := request
			resume.Fault = FaultNone
			resume.FaultBatch = 0
			resumeReport, err := reopened.BackfillLegacy(resume)
			if err != nil {
				t.Fatalf("resume failed: %v", err)
			}
			if !resumeReport.Resumed || resumeReport.Status != "completed" {
				t.Fatalf("resume report wrong: %#v", resumeReport)
			}
			if resumeReport.CompletedBatches != 5 || len(resumeReport.Sequences) != 5 {
				t.Fatalf("expected all 5 batches after resume, got %#v", resumeReport)
			}
			ibAssertHealthy(t, reopened)
			state := reopened.DurableState()
			if state.Sequence != 6 || len(state.Rows) != 10 {
				t.Fatalf("final state seq=%d rows=%d want 6/10", state.Sequence, len(state.Rows))
			}
			// Every legacy content identity exists exactly once with its original time.
			byID := make(map[string]temporal.Row, len(state.Rows))
			for _, row := range state.Rows {
				if _, exists := byID[row.ID]; exists {
					t.Fatalf("duplicate row id after resume: %s", row.ID)
				}
				byID[row.ID] = row
			}
			for _, template := range rows {
				found := false
				for _, row := range state.Rows {
					if row.Key == template.Key && row.Valid == template.Valid && row.Recorded.From == template.Recorded.From {
						found = true
						if !row.Recorded.To.Infinite {
							t.Fatalf("preserved recorded interval lost open end for %s", row.Key)
						}
					}
				}
				if !found {
					t.Fatalf("legacy row %s %s@%d missing after resume", template.Key, template.Valid, template.Recorded.From)
				}
			}

			// A further reopen and repeat import stay idempotent.
			again, err := Open(directory)
			if err != nil {
				t.Fatal(err)
			}
			repeat, err := again.BackfillLegacy(resume)
			if err != nil {
				t.Fatalf("repeat import failed: %v", err)
			}
			if !repeat.Replayed || again.state.Sequence != 6 || len(again.state.Rows) != 10 {
				t.Fatalf("duplicate resume created rows: %#v seq=%d rows=%d", repeat, again.state.Sequence, len(again.state.Rows))
			}
			ibAssertHealthy(t, again)
		})
	}
}

func TestBackfillDuplicateFileUnderNewIdentityIsAdopted(t *testing.T) {
	db := ibOpenTestDatabase(t)
	_, rows, digest := ibEncodeLegacyFixture(t, ibLegacyFixtureRows())

	first, err := db.BackfillLegacy(BackfillRequest{
		ImportID: "job-a", RequestID: "job-a", FileDigest: digest, Rows: rows, BatchSize: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if first.Sequences[0] != 1 || first.Sequences[1] != 2 {
		t.Fatalf("empty-db backfill sequences: %v", first.Sequences)
	}

	// Same bytes under a brand-new import identity must adopt the completed job.
	second, err := db.BackfillLegacy(BackfillRequest{
		ImportID: "job-b", RequestID: "job-b", FileDigest: digest, Rows: rows, BatchSize: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !second.Replayed || !second.Resumed || second.ImportID != "job-a" {
		t.Fatalf("duplicate file was not adopted/replayed: %#v", second)
	}
	state := db.DurableState()
	if state.Sequence != 2 || len(state.Rows) != 3 {
		t.Fatalf("duplicate import changed state: seq=%d rows=%d", state.Sequence, len(state.Rows))
	}

	// Reusing the same import identity is the ordinary idempotent resume.
	third, err := db.BackfillLegacy(BackfillRequest{
		ImportID: "job-a", RequestID: "job-a", FileDigest: digest, Rows: rows, BatchSize: 2,
	})
	if err != nil || !third.Replayed {
		t.Fatalf("same-job repeat should replay: %#v err=%v", third, err)
	}
}

func TestBackfillMaxBatchesStopAndResume(t *testing.T) {
	db := ibOpenTestDatabase(t)
	_, rows, digest := ibEncodeLegacyFixture(t, ibBigLegacyRows())
	stop, err := db.BackfillLegacy(BackfillRequest{
		ImportID: "partial", RequestID: "partial", FileDigest: digest,
		Rows: rows, BatchSize: 2, MaxBatches: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if stop.Status != "in_progress" || stop.StoppedAfter != 2 || stop.CompletedBatches != 2 {
		t.Fatalf("unexpected stop report: %#v", stop)
	}
	if db.state.Sequence != 2 {
		t.Fatalf("stop should leave two committed batches, seq=%d", db.state.Sequence)
	}
	done, err := db.BackfillLegacy(BackfillRequest{
		ImportID: "partial", RequestID: "partial", FileDigest: digest, Rows: rows, BatchSize: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if done.Status != "completed" || done.CompletedBatches != 5 {
		t.Fatalf("resume after max-batches did not finish: %#v", done)
	}
	ibAssertHealthy(t, db)
	if len(db.state.Rows) != 9 || db.state.Sequence != 5 {
		t.Fatalf("final rows=%d seq=%d", len(db.state.Rows), db.state.Sequence)
	}
}

func TestBackfillInterleavedLiveWritesKeepChainIntact(t *testing.T) {
	db := ibOpenTestDatabase(t)
	ibSeedLive(t, db, "seed/key", 0, 10, 1000, `"seed"`)

	rows := make([]temporal.Row, 0, 12)
	for i := 0; i < 12; i++ {
		key := fmt.Sprintf("hook/K%02d", i/2)
		from := int64((i % 2) * 100)
		to := int64(100 * ((i % 2) + 1))
		rows = append(rows, temporal.Row{
			ID:       temporal.StableLegacyRowID(key, temporal.MustInterval(from, temporal.Finite(to)), 200+int64(i), temporal.MustValue(fmt.Sprintf(`%d`, i)), i),
			Key:      key,
			Valid:    temporal.MustInterval(from, temporal.Finite(to)),
			Recorded: temporal.MustInterval(200+int64(i), temporal.Infinity()),
			Value:    temporal.MustValue(fmt.Sprintf(`%d`, i)),
		})
	}
	_, digest := func() ([]byte, string) {
		data, _ := json.Marshal(struct {
			Rows []temporal.Row `json:"rows"`
		}{Rows: rows})
		sum := sha256.Sum256(data)
		return data, hex.EncodeToString(sum[:])
	}()

	report, err := db.BackfillLegacy(BackfillRequest{
		ImportID: "interleave", RequestID: "interleave", FileDigest: digest,
		Rows: rows, BatchSize: 2,
		BeforeBatch: func(batchIndex int, batchRequestID string) error {
			_, commitErr := db.Commit(GroupRequest{
				RequestID:   fmt.Sprintf("hook-live-%d", batchIndex),
				RecordedAt:  int64(9000 + batchIndex*100),
				Corrections: []write.Correction{testCorrection(t, fmt.Sprintf("hook/live/%d", batchIndex), 0, 10, `"hook"`)},
			})
			return commitErr
		},
	})
	if err != nil {
		t.Fatalf("interleaved backfill failed: %v", err)
	}
	if report.CompletedBatches != 6 {
		t.Fatalf("expected 6 batches, got %#v", report)
	}
	ibAssertHealthy(t, db)
	state := db.DurableState()
	// 1 seed + 12 legacy + 6 hook live commits.
	if len(state.Rows) != 19 {
		t.Fatalf("expected 19 rows after interleaving, got %d", len(state.Rows))
	}
	if state.Sequence != 13 {
		t.Fatalf("expected sequence 13 (1 seed + 6 backfill + 6 live), got %d", state.Sequence)
	}
}

func TestBackfillConcurrentLiveWriters(t *testing.T) {
	db := ibOpenTestDatabase(t)
	ibSeedLive(t, db, "seed/key", 0, 10, 1000, `"seed"`)
	_, rows, digest := ibEncodeLegacyFixture(t, ibBigLegacyRows())

	var clockMu sync.Mutex
	clock := int64(5000)
	var writers sync.WaitGroup
	var failures int64
	for g := 0; g < 6; g++ {
		writers.Add(1)
		go func(g int) {
			defer writers.Done()
			for j := 0; j < 4; j++ {
				requestID := fmt.Sprintf("concurrent-live-%d-%d", g, j)
				correction := testCorrection(t, fmt.Sprintf("live/%d/%d", g, j), 0, 10, `"x"`)
				var lastErr error
				for attempt := 0; attempt < 50; attempt++ {
					clockMu.Lock()
					clock++
					recordedAt := clock
					clockMu.Unlock()
					_, lastErr = db.Commit(GroupRequest{
						RequestID: requestID, RecordedAt: recordedAt,
						Corrections: []write.Correction{correction},
					})
					if lastErr == nil {
						break
					}
					// A concurrent commit may have advanced the clock first;
					// clients retry with a later recorded instant.
					if !strings.Contains(lastErr.Error(), "must be greater than last commit time") {
						break
					}
				}
				if lastErr != nil {
					atomic.AddInt64(&failures, 1)
					t.Errorf("concurrent commit %s failed: %v", requestID, lastErr)
				}
			}
		}(g)
	}

	report, err := db.BackfillLegacy(BackfillRequest{
		ImportID: "concurrent-job", RequestID: "concurrent-job",
		FileDigest: digest, Rows: rows, BatchSize: 3,
	})
	if err != nil {
		t.Fatalf("backfill under concurrent writers failed: %v", err)
	}
	writers.Wait()
	if atomic.LoadInt64(&failures) != 0 {
		t.Fatalf("concurrent writer failures observed")
	}
	if report.Status != "completed" {
		t.Fatalf("backfill did not complete: %#v", report)
	}
	ibAssertHealthy(t, db)
	state := db.DurableState()
	// 1 seed + 9 legacy + 24 concurrent live rows.
	if len(state.Rows) != 34 {
		t.Fatalf("expected exactly 34 rows, got %d", len(state.Rows))
	}
	if state.Ledger.LastSequence() != state.Sequence {
		t.Fatalf("ledger sequence %d != state %d", state.Ledger.LastSequence(), state.Sequence)
	}
}

// ibHistoryForTest is a small test-only accessor kept next to the tx tests.
func (db *Database) ibHistoryForTest(key string) []temporal.Row {
	state := db.DurableState()
	var out []temporal.Row
	for _, row := range state.Rows {
		if row.Key == key {
			out = append(out, row.Clone())
		}
	}
	temporal.SortRows(out)
	return out
}

// TestBackfillRuntimeLiveConflictRefusesBatch proves that a live write landing
// between batches cannot force an overlapping row into the snapshot: the
// pending batch is rejected before journaling, the committed prefix stays
// healthy, and reopen recovers exactly that prefix.
func TestBackfillRuntimeLiveConflictRefusesBatch(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "bank")
	db, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	ibSeedLive(t, db, "seed/key", 0, 10, 1000, `"seed"`)

	legacy := []temporal.LegacyRow{
		{Key: "clean/A", ValidFrom: 0, ValidThrough: 9, RecordedAt: 100, Value: json.RawMessage(`"a"`)},
		{Key: "clean/B", ValidFrom: 0, ValidThrough: 9, RecordedAt: 100, Value: json.RawMessage(`"b"`)},
		{Key: "collide/K", ValidFrom: 0, ValidThrough: 99, RecordedAt: 200, Value: json.RawMessage(`"legacy"`)},
	}
	_, rows, digest := ibEncodeLegacyFixture(t, legacy)

	_, err = db.BackfillLegacy(BackfillRequest{
		ImportID: "runtime-conflict", RequestID: "runtime-conflict", FileDigest: digest,
		Rows: rows, BatchSize: 2,
		BeforeBatch: func(batchIndex int, batchRequestID string) error {
			if batchIndex != 1 {
				return nil
			}
			// A live write claims the same double-time region as the pending
			// third legacy row before its batch is committed.
			_, commitErr := db.Commit(GroupRequest{
				RequestID:   "late-live-collision",
				RecordedAt:  9000,
				Corrections: []write.Correction{testCorrection(t, "collide/K", 0, 100, `"live-collision"`)},
			})
			return commitErr
		},
	})
	var conflictErr *LegacyConflictError
	if !errors.As(err, &conflictErr) || !conflictErr.Runtime {
		t.Fatalf("expected runtime LegacyConflictError, got %v", err)
	}

	// The offending batch wrote no frame; the committed prefix (seed, batch 0,
	// and the interleaved live write) is a valid, healthy generation.
	state := db.DurableState()
	if state.Sequence != 3 || len(state.Rows) != 4 {
		t.Fatalf("unexpected state after runtime conflict: seq=%d rows=%d", state.Sequence, len(state.Rows))
	}
	ibAssertHealthy(t, db)
	journal, err := db.InspectJournal()
	if err != nil {
		t.Fatal(err)
	}
	if journal.CommittedFrames != 3 {
		t.Fatalf("expected 3 committed frames (seed, batch0, live), got %d", journal.CommittedFrames)
	}

	// Reopen recovers the same prefix; the live authority remains and the
	// conflicting legacy row is absent.
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	ibAssertHealthy(t, reopened)
	authority, err := query.Point(reopened.Snapshot(), "collide/K", 50, 9100)
	if err != nil || !authority.Found || authority.Row.Value.String() != `"live-collision"` {
		t.Fatalf("live collision authority wrong: %#v err=%v", authority, err)
	}
	for _, row := range reopened.DurableState().Rows {
		if row.Key == "collide/K" && row.Value.String() == `"legacy"` {
			t.Fatalf("conflicting legacy row was persisted: %s", row.ID)
		}
	}
}
