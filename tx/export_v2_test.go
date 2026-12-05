package tx

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"intervalbank/audit"
	"intervalbank/query"
	"intervalbank/temporal"
	"intervalbank/write"
)

func v2TestCorrection(t *testing.T, key string, from, to int64, value string) write.Correction {
	t.Helper()
	correction, err := write.NewCorrection(key, from, temporal.Finite(to), json.RawMessage(value), "v2-test")
	if err != nil {
		t.Fatal(err)
	}
	return correction
}

func v2TombstoneCorrection(t *testing.T, key string, from, to int64) write.Correction {
	t.Helper()
	correction := v2TestCorrection(t, key, from, to, `null`)
	correction.Tombstone = true
	return correction
}

// setupV2TwoGenerations builds a two-key bank, commits two generations, and
// exports each into the same chunked bundle so generation 2 reuses blocks.
func setupV2TwoGenerations(t *testing.T) (*Database, string, []GroupRequest) {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	req1 := GroupRequest{RequestID: "req-1", RecordedAt: 100, Corrections: []write.Correction{
		v2TestCorrection(t, "price/A", 0, 100, `{"currency":"USD","amount":10}`),
		v2TestCorrection(t, "status/B", -5, 50, `"active"`),
	}}
	req2 := GroupRequest{RequestID: "req-2", RecordedAt: 200, Corrections: []write.Correction{
		v2TestCorrection(t, "price/A", 20, 40, `{"currency":"USD","amount":8}`),
	}}
	if _, err := db.Commit(req1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(req2); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(t.TempDir(), "v2-bundle")
	if _, err := db.ExportV2(bundle); err != nil {
		t.Fatalf("export generation 1: %v", err)
	}
	// A third commit touches only status/B, so its row block changes while the
	// price/A blocks and all older receipt/request blocks are reused.
	req3 := GroupRequest{RequestID: "req-3", RecordedAt: 300, Corrections: []write.Correction{
		v2TombstoneCorrection(t, "status/B", 0, 10),
	}}
	if _, err := db.Commit(req3); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExportV2(bundle); err != nil {
		t.Fatalf("export generation 2: %v", err)
	}
	return db, bundle, []GroupRequest{req1, req2, req3}
}

func countV2ChunkFiles(t *testing.T, bundle string) int {
	t.Helper()
	var count int
	err := filepath.WalkDir(filepath.Join(bundle, v2ChunksDir), func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return count
}

func TestExportV2ReusesIdenticalBlocksAndWritesOnlyChanges(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	req1 := GroupRequest{RequestID: "g1", RecordedAt: 10, Corrections: []write.Correction{
		v2TestCorrection(t, "a", 0, 10, `1`),
		v2TestCorrection(t, "b", 0, 10, `2`),
	}}
	if _, err := db.Commit(req1); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(t.TempDir(), "bundle")
	first, err := db.ExportV2(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if first.Generation != 1 || first.ChunksTotal != 4 || first.ChunksWritten != 4 || first.ChunksReused != 0 {
		t.Fatalf("unexpected first report: %#v", first)
	}
	if first.RowChunks != 2 || first.ReceiptChunks != 1 || first.RequestChunks != 1 {
		t.Fatalf("unexpected chunk kind counts: %#v", first)
	}
	if got := countV2ChunkFiles(t, bundle); got != 4 {
		t.Fatalf("expected 4 chunk files after gen1, got %d", got)
	}

	// Re-exporting the identical state writes no blocks at all, only a new
	// root manifest and pointer.
	identical, err := db.ExportV2(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if identical.Generation != 2 || identical.ChunksWritten != 0 || identical.ChunksReused != 4 {
		t.Fatalf("identical re-export must reuse every block: %#v", identical)
	}
	if entries, err := os.ReadDir(filepath.Join(bundle, v2ManifestsDir)); err != nil || len(entries) != 2 {
		t.Fatalf("expected 2 immutable manifests, entries=%v err=%v", entries, err)
	}

	// New generation changes only key a: its row block, the new receipt, and
	// the new request record. Key b's row block and all old blocks are reused.
	req2 := GroupRequest{RequestID: "g2", RecordedAt: 20, Corrections: []write.Correction{
		v2TestCorrection(t, "a", 0, 10, `3`),
	}}
	if _, err := db.Commit(req2); err != nil {
		t.Fatal(err)
	}
	next, err := db.ExportV2(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if next.Generation != 3 {
		t.Fatalf("expected generation 3, got %d", next.Generation)
	}
	if next.ChunksTotal != 6 {
		t.Fatalf("expected 6 refs in root list, got %d", next.ChunksTotal)
	}
	if next.ChunksWritten != 3 || next.ChunksReused != 3 {
		t.Fatalf("expected 3 written/3 reused, got written=%d reused=%d report=%#v", next.ChunksWritten, next.ChunksReused, next)
	}
	if got := countV2ChunkFiles(t, bundle); got != 7 {
		t.Fatalf("expected 7 distinct content blocks on disk, got %d", got)
	}

	tip, err := ReadV2Bundle(bundle)
	if err != nil {
		t.Fatalf("tip bundle must verify: %v", err)
	}
	if tip.Report.Generation != 3 || !tip.Report.ChainIntact || tip.Report.ChunksVerified != 6 {
		t.Fatalf("unexpected tip report: %#v", tip.Report)
	}
	gen1, err := ReadV2Generation(bundle, 1)
	if err != nil {
		t.Fatalf("historical generation 1 must remain readable: %v", err)
	}
	if gen1.State.Sequence != 1 || len(gen1.State.Rows) != 2 {
		t.Fatalf("generation 1 state wrong: seq=%d rows=%d", gen1.State.Sequence, len(gen1.State.Rows))
	}
	// The unchanged key-b block digest is identical across generations.
	gen1B := v2RefFor(t, gen1.Manifest, V2ChunkRows, "b", "")
	tipB := v2RefFor(t, tip.Manifest, V2ChunkRows, "b", "")
	if gen1B.Digest != tipB.Digest {
		t.Fatalf("unchanged key b block was not reused: %s vs %s", gen1B.Digest, tipB.Digest)
	}
	gen1A := v2RefFor(t, gen1.Manifest, V2ChunkRows, "a", "")
	tipA := v2RefFor(t, tip.Manifest, V2ChunkRows, "a", "")
	if gen1A.Digest == tipA.Digest {
		t.Fatalf("changed key a block digest must differ across generations")
	}
}

func v2RefFor(t *testing.T, manifest V2Manifest, kind, key, requestID string) V2ChunkRef {
	t.Helper()
	for _, ref := range manifest.Chunks {
		if ref.Kind != kind {
			continue
		}
		if key != "" && ref.Key != key {
			continue
		}
		if requestID != "" && ref.RequestID != requestID {
			continue
		}
		return ref
	}
	t.Fatalf("ref kind=%s key=%q request=%q not found in generation %d", kind, key, requestID, manifest.Generation)
	return V2ChunkRef{}
}

func TestV2MissingBlockRejectedBeforeRestore(t *testing.T) {
	_, bundle, _ := setupV2TwoGenerations(t)
	bundleOK, err := ReadV2Bundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	ref := bundleOK.Manifest.Chunks[0]
	blockPath := v2ChunkPath(bundle, ref.Digest)
	if err := os.Remove(blockPath); err != nil {
		t.Fatal(err)
	}
	if err := VerifyV2Bundle(bundle); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("expected missing-block rejection, got %v", err)
	}
	target := filepath.Join(t.TempDir(), "restored")
	if _, err := RestoreV2(bundle, target); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("restore must refuse missing block, got %v", err)
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("restore target must not be created after failed verification, stat err=%v", err)
	}
}

func TestV2CorruptBlockRejectedBeforeRestore(t *testing.T) {
	_, bundle, _ := setupV2TwoGenerations(t)
	bundleOK, err := ReadV2Bundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	ref := bundleOK.Manifest.Chunks[0]
	blockPath := v2ChunkPath(bundle, ref.Digest)
	data, err := os.ReadFile(blockPath)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 0xFF // flip one byte: same length, wrong content hash
	if err := os.WriteFile(blockPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadV2Bundle(bundle); err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("expected wrong-block digest rejection, got %v", err)
	}
	if _, err := RestoreV2(bundle, filepath.Join(t.TempDir(), "restored")); err == nil {
		t.Fatalf("restore must refuse corrupted block")
	}

	// Replacing a block with unrelated bytes also fails size/hash checks.
	if err := os.WriteFile(blockPath, []byte("not-a-chunk"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyV2Bundle(bundle); err == nil {
		t.Fatalf("expected corrupted replacement block to be rejected")
	}
}

func TestV2StaleManifestSplicingRejected(t *testing.T) {
	_, bundle, _ := setupV2TwoGenerations(t)

	// Splice a genuine generation-1 manifest over the generation-2 root list
	// path: root pointer binding and generation checks must reject it.
	gen1Bytes, err := os.ReadFile(v2ManifestPath(bundle, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(v2ManifestPath(bundle, 2), gen1Bytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadV2Bundle(bundle); err == nil {
		t.Fatalf("stale manifest copied over current root list must be rejected")
	}

	// Restore the tip manifest and tamper the sealed root pointer instead.
	tipBytes, err := os.ReadFile(v2ManifestPath(bundle, 2))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(v2ManifestPath(bundle, 2), tipBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	rootPath := filepath.Join(bundle, v2RootFile)
	rootBytes, err := os.ReadFile(rootPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := strings.Replace(string(rootBytes), `"generation": 2`, `"generation": 1`, 1)
	if tampered == string(rootBytes) {
		t.Fatalf("test setup: root generation field not found")
	}
	if err := os.WriteFile(rootPath, []byte(tampered), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadV2Bundle(bundle); err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("tampered root pointer must fail its seal, got %v", err)
	}

	// A stale/foreign manifest appended as a newer generation is a splice and
	// must be rejected by the chain/set check. Restore the sealed root first.
	if err := os.WriteFile(rootPath, rootBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(v2ManifestPath(bundle, 3), gen1Bytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadV2Bundle(bundle); err == nil {
		t.Fatalf("extra spliced manifest generation must be rejected")
	}

	// A manifest body placed at root.json with the wrong format tag is rejected.
	if err := os.WriteFile(rootPath, gen1Bytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadV2Bundle(bundle); err == nil {
		t.Fatalf("manifest bytes used as root pointer must be rejected")
	}
}

func TestMigrateV1ExportToV2MatchesOriginalGenerationItemByItem(t *testing.T) {
	db, _, requests := setupV2TwoGenerations(t)
	original := db.DurableState()

	v1Path := filepath.Join(t.TempDir(), "generation-v1.json")
	if _, err := db.Export(v1Path); err != nil {
		t.Fatal(err)
	}
	// The v1 file remains readable and fully self-verifying.
	v1Envelope, err := ReadExport(v1Path)
	if err != nil {
		t.Fatalf("v1 export must still be readable: %v", err)
	}

	bundle := filepath.Join(t.TempDir(), "migrated-v2")
	report, err := MigrateExportV1ToV2(v1Path, bundle)
	if err != nil {
		t.Fatalf("migrate v1 -> v2: %v", err)
	}
	if report.Generation != 1 || report.Sequence != v1Envelope.Sequence {
		t.Fatalf("migration report identity mismatch: %#v envelope seq=%d", report, v1Envelope.Sequence)
	}
	if report.AuditRoot != v1Envelope.AuditRoot || report.SnapshotDigest != v1Envelope.SnapshotDigest {
		t.Fatalf("migration root/digest must match v1 envelope")
	}
	if report.ChunksTotal != report.RowChunks+report.ReceiptChunks+report.RequestChunks {
		t.Fatalf("chunk counts do not sum: %#v", report)
	}

	// Restore through both paths into fresh directories.
	v1DB, err := RestoreExport(filepath.Join(t.TempDir(), "from-v1"), v1Envelope)
	if err != nil {
		t.Fatalf("restore v1: %v", err)
	}
	v2DB, err := RestoreV2(bundle, filepath.Join(t.TempDir(), "from-v2"))
	if err != nil {
		t.Fatalf("restore migrated v2: %v", err)
	}
	s1 := v1DB.DurableState()
	s2 := v2DB.DurableState()
	if !reflect.DeepEqual(s1, s2) {
		t.Fatalf("v1-restored and v2-restored durable states differ\nv1=%#v\nv2=%#v", s1, s2)
	}
	if !reflect.DeepEqual(original, s2) {
		t.Fatalf("migrated v2 state differs from original generation")
	}
	if validation := v2DB.Validate(); !validation.Healthy {
		t.Fatalf("restored v2 database unhealthy: %v", validation.Problems)
	}

	// Audit chain item-by-item: every receipt sequence, root, and change.
	if len(s2.Ledger.Receipts) != len(original.Ledger.Receipts) {
		t.Fatalf("ledger length %d != original %d", len(s2.Ledger.Receipts), len(original.Ledger.Receipts))
	}
	for idx := range original.Ledger.Receipts {
		want := original.Ledger.Receipts[idx]
		got := s2.Ledger.Receipts[idx]
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("audit receipt %d differs:\nwant=%#v\ngot =%#v", idx+1, want, got)
		}
		if root, ok := s2.Ledger.ReceiptAt(want.Sequence); !ok || root.Root != want.Root {
			t.Fatalf("receipt chain root for sequence %d not preserved", want.Sequence)
		}
	}
	if err := s2.Ledger.Validate(); err != nil {
		t.Fatalf("restored audit chain invalid: %v", err)
	}
	if report2 := audit.CheckConsistency(s2.Rows, &s2.Ledger); !report2.Healthy {
		t.Fatalf("audit consistency failed: %#v", report2.Findings)
	}

	// Idempotency receipts item-by-item: the request registry and every
	// stored receipt result must survive migration, and re-committing the same
	// request must return the original receipt with replayed=true.
	if len(s2.Requests) != len(original.Requests) {
		t.Fatalf("request table length %d != original %d", len(s2.Requests), len(original.Requests))
	}
	for requestID, wantRecord := range original.Requests {
		gotRecord, ok := s2.Requests[requestID]
		if !ok {
			t.Fatalf("request %q missing after migration", requestID)
		}
		if !reflect.DeepEqual(gotRecord, wantRecord) {
			t.Fatalf("request record %q differs:\nwant=%#v\ngot =%#v", requestID, wantRecord, gotRecord)
		}
	}
	for _, request := range requests {
		replayed, err := v2DB.Commit(request)
		if err != nil {
			t.Fatalf("replay %q after migration: %v", request.RequestID, err)
		}
		if !replayed.Replayed {
			t.Fatalf("request %q must be reported as replayed", request.RequestID)
		}
		stored := s2.Requests[request.RequestID].Result
		if replayed.Sequence != stored.Sequence || replayed.Transaction != stored.Transaction ||
			replayed.RequestDigest != stored.RequestDigest || replayed.AuditRoot != stored.AuditRoot ||
			!reflect.DeepEqual(replayed.Changes, stored.Changes) {
			t.Fatalf("replayed receipt for %q does not match original: replay=%#v stored=%#v", request.RequestID, replayed, stored)
		}
	}
	if s2After := v2DB.DurableState(); s2After.Sequence != original.Sequence || len(s2After.Requests) != len(original.Requests) {
		t.Fatalf("idempotent replays mutated restored state: seq=%d requests=%d", s2After.Sequence, len(s2After.Requests))
	}
	conflicting := requests[0]
	conflicting.Corrections = []write.Correction{v2TestCorrection(t, "price/A", 0, 100, `"different"`)}
	if _, err := v2DB.Commit(conflicting); err == nil {
		t.Fatalf("same request id with different input must still be rejected after migration")
	}

	// Queries item-by-item across boundary and recorded-time views.
	probes := []struct {
		key        string
		validAt    int64
		recordedAt int64
	}{
		{"price/A", 10, 150}, {"price/A", 30, 150}, {"price/A", 30, 200},
		{"price/A", 30, 250}, {"price/A", 10, 250}, {"price/A", 50, 250},
		{"price/A", 20, 200}, {"price/A", 40, 250},
		{"status/B", 0, 150}, {"status/B", 5, 250}, {"status/B", 5, 350},
		{"status/B", -3, 350}, {"status/B", 20, 350}, {"status/B", 0, 300},
	}
	snap1 := v1DB.Snapshot()
	snap2 := v2DB.Snapshot()
	for _, probe := range probes {
		r1, err1 := query.Point(snap1, probe.key, probe.validAt, probe.recordedAt)
		r2, err2 := query.Point(snap2, probe.key, probe.validAt, probe.recordedAt)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("probe %+v error mismatch: v1=%v v2=%v", probe, err1, err2)
		}
		if err1 != nil || !reflect.DeepEqual(r1, r2) {
			t.Fatalf("probe %+v query mismatch:\nv1=%#v\nv2=%#v", probe, r1, r2)
		}
	}
	if got, err := query.Point(snap2, "price/A", 30, 250); err != nil || !got.Found || got.Row.Value.String() != `{"amount":8,"currency":"USD"}` {
		t.Fatalf("migrated retroactive view wrong: %#v err=%v", got, err)
	}
	if got, err := query.Point(snap2, "status/B", 5, 350); err != nil || got.Found || !got.Deleted {
		t.Fatalf("migrated tombstone view wrong: %#v err=%v", got, err)
	}
}

func TestMigrateLegacyFixtureFileToV2(t *testing.T) {
	fixture := filepath.Join("..", "examples", "legacy-v1.json")
	if _, err := os.Stat(fixture); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(t.TempDir(), "legacy-bundle")
	report, err := MigrateLegacyV1RowsToV2(fixture, bundle, "legacy")
	if err != nil {
		t.Fatalf("migrate legacy fixture: %v", err)
	}
	if report.Generation != 1 || report.Sequence != 1 || len(report.AuditRoot) != 64 {
		t.Fatalf("unexpected legacy migration report: %#v", report)
	}
	restored, err := RestoreV2(bundle, filepath.Join(t.TempDir(), "legacy-restored"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := query.Point(restored.Snapshot(), "price/A", 10, 100)
	if err != nil || !result.Found || result.Row.Value.String() != `{"amount":12,"currency":"USD"}` {
		t.Fatalf("legacy boundary query after v2 migration wrong: %#v err=%v", result, err)
	}
	if validation := restored.Validate(); !validation.Healthy {
		t.Fatalf("legacy migrated database unhealthy: %v", validation.Problems)
	}
}

// TestV2AppendRecoversFromOrphanManifest simulates a crash between writing a
// generation manifest and updating root.json: the root still points at gen 1
// while manifest-000002.json exists. The next append must reuse slot 2 (atomically
// replacing the orphan) and leave a fully verifiable contiguous chain.
func TestV2AppendRecoversFromOrphanManifest(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bank"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "one", RecordedAt: 10, Corrections: []write.Correction{
		v2TestCorrection(t, "a", 0, 10, `1`),
	}}); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(t.TempDir(), "bundle")
	if _, err := db.ExportV2(bundle); err != nil {
		t.Fatal(err)
	}
	rootGen1, err := os.ReadFile(filepath.Join(bundle, v2RootFile))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(GroupRequest{RequestID: "two", RecordedAt: 20, Corrections: []write.Correction{
		v2TestCorrection(t, "b", 0, 10, `2`),
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExportV2(bundle); err != nil { // normal gen 2
		t.Fatal(err)
	}
	// Roll the root pointer back to generation 1, leaving the gen-2 manifest
	// in place exactly as an interrupted write would.
	if err := os.WriteFile(filepath.Join(bundle, v2RootFile), rootGen1, 0o600); err != nil {
		t.Fatal(err)
	}
	retry, err := db.ExportV2(bundle)
	if err != nil {
		t.Fatalf("append after orphan manifest must recover: %v", err)
	}
	if retry.Generation != 2 {
		t.Fatalf("retry must reuse generation slot 2, got %d", retry.Generation)
	}
	bundleOK, err := ReadV2Bundle(bundle)
	if err != nil {
		t.Fatalf("recovered bundle must verify: %v", err)
	}
	if len(bundleOK.Report.ManifestGenerations) != 2 || bundleOK.Report.Generation != 2 {
		t.Fatalf("chain should be exactly generations 1..2: %#v", bundleOK.Report)
	}
	if _, err := RestoreV2(bundle, filepath.Join(t.TempDir(), "restored")); err != nil {
		t.Fatalf("restore after recovery failed: %v", err)
	}
}

func TestV2BundleEmptyDatabaseRoundTrip(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "empty"))
	if err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(t.TempDir(), "empty-bundle")
	report, err := db.ExportV2(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if report.ChunksTotal != 0 || report.Generation != 1 || report.AuditRoot != audit.GenesisRoot {
		t.Fatalf("unexpected empty export report: %#v", report)
	}
	bundleOK, err := ReadV2Bundle(bundle)
	if err != nil {
		t.Fatalf("empty bundle must verify: %v", err)
	}
	if bundleOK.State.Sequence != 0 || len(bundleOK.State.Rows) != 0 {
		t.Fatalf("empty bundle state wrong: %#v", bundleOK.State)
	}
	restored, err := RestoreV2(bundle, filepath.Join(t.TempDir(), "empty-restore"))
	if err != nil {
		t.Fatal(err)
	}
	if restored.DurableState().Sequence != 0 {
		t.Fatalf("empty restore sequence wrong")
	}
}
