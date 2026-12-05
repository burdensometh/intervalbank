package tx

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"intervalbank/audit"
	"intervalbank/index"
	"intervalbank/temporal"
)

// V2 chunked export format.
//
// A v2 bundle is a directory of content-addressed blocks plus a chained root
// manifest list:
//
//	<bundle>/
//	  root.json                      sealed pointer to the current root manifest
//	  manifests/manifest-000001.json  sealed root list for generation 1
//	  manifests/manifest-000002.json  sealed root list for generation 2 ...
//	  chunks/<ab>/<sha256>.json       canonical payload block, named by digest
//
// Every generation enumerates the complete block set needed to reconstruct the
// state at that generation. Blocks are content addressed, so identical row
// partitions, immutable receipts, and immutable request records are stored
// once and reused by every later generation that still references them. A new
// generation writes only the blocks whose bytes changed plus its own root
// manifest and the atomic root pointer update.
//
// Recovery is fail-closed: the root pointer seal, the manifest seal and chain
// linkage, the presence and SHA-256 of every referenced block, block/metadata
// agreement, and the full row/ledger/lineage/snapshot/index validation must all
// pass before a database is restored. A missing block, a corrupted block, or a
// spliced/stale manifest is rejected.

const (
	// V2FormatRoot is the format tag of root.json pointers.
	V2FormatRoot = "intervalbank-export-root-v2"
	// V2FormatManifest is the format tag of a generation root manifest.
	V2FormatManifest = "intervalbank-export-v2"

	V2ChunkRows    = "rows"    // payload: []temporal.Row for one key partition
	V2ChunkReceipt = "receipt" // payload: audit.Receipt for one ledger sequence
	V2ChunkRequest = "request" // payload: RequestRecord for one request id

	v2RootFile        = "root.json"
	v2ManifestsDir    = "manifests"
	v2ChunksDir       = "chunks"
	v2ManifestPrefix  = "manifest-"
	v2ManifestSuffix  = ".json"
	v2ManifestNumberW = 6
)

var (
	v2DigestPattern       = regexp.MustCompile(`^[0-9a-f]{64}$`)
	v2ManifestNamePattern = regexp.MustCompile(`^manifest-([0-9]{6})\.json$`)
)

// V2ChunkRef is one entry in a root manifest's complete block list.
type V2ChunkRef struct {
	Kind      string `json:"kind"`
	Digest    string `json:"digest"`
	Size      int    `json:"size"`
	Key       string `json:"key,omitempty"`
	Sequence  uint64 `json:"sequence,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	Count     int    `json:"count,omitempty"`
}

// V2Manifest is the sealed root list for one export generation.
type V2Manifest struct {
	Format         string       `json:"format"`
	BundleID       string       `json:"bundle_id"`
	Generation     uint64       `json:"generation"`
	CreatedUnixNS  int64        `json:"created_unix_ns"`
	Sequence       uint64       `json:"sequence"`
	LastRecordedAt int64        `json:"last_recorded_at"`
	AuditRoot      string       `json:"audit_root"`
	SnapshotDigest string       `json:"snapshot_digest"`
	ParentDigest   string       `json:"parent_digest"`
	Chunks         []V2ChunkRef `json:"chunks"`
	ManifestDigest string       `json:"manifest_digest"`
}

// V2RootPointer is the atomically updated pointer to the current root manifest.
type V2RootPointer struct {
	Format         string `json:"format"`
	BundleID       string `json:"bundle_id"`
	Generation     uint64 `json:"generation"`
	ManifestPath   string `json:"manifest_path"`
	ManifestDigest string `json:"manifest_digest"`
	RootDigest     string `json:"root_digest"`
}

// V2ExportReport describes one incremental generation write.
type V2ExportReport struct {
	BundleDirectory string `json:"bundle_directory"`
	Format          string `json:"format"`
	BundleID        string `json:"bundle_id"`
	Generation      uint64 `json:"generation"`
	ManifestPath    string `json:"manifest_path"`
	ManifestDigest  string `json:"manifest_digest"`
	RootDigest      string `json:"root_digest"`
	Sequence        uint64 `json:"sequence"`
	LastRecordedAt  int64  `json:"last_recorded_at"`
	AuditRoot       string `json:"audit_root"`
	SnapshotDigest  string `json:"snapshot_digest"`
	ChunksTotal     int    `json:"chunks_total"`
	ChunksWritten   int    `json:"chunks_written"`
	ChunksReused    int    `json:"chunks_reused"`
	RowChunks       int    `json:"row_chunks"`
	ReceiptChunks   int    `json:"receipt_chunks"`
	RequestChunks   int    `json:"request_chunks"`
	ChunkBytes      int64  `json:"chunk_bytes"`
	NewChunkBytes   int64  `json:"new_chunk_bytes"`
}

// V2ChunkCheck is the per-block verification outcome.
type V2ChunkCheck struct {
	Kind      string `json:"kind"`
	Key       string `json:"key,omitempty"`
	Sequence  uint64 `json:"sequence,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	Digest    string `json:"digest"`
	Size      int    `json:"size"`
	Present   bool   `json:"present"`
	HashMatch bool   `json:"hash_match"`
	Decoded   bool   `json:"decoded"`
}

// V2VerificationReport is the incremental-verification result for a bundle.
type V2VerificationReport struct {
	Healthy             bool           `json:"healthy"`
	BundleDirectory     string         `json:"bundle_directory"`
	BundleID            string         `json:"bundle_id"`
	Generation          uint64         `json:"generation"`
	Sequence            uint64         `json:"sequence"`
	AuditRoot           string         `json:"audit_root"`
	ManifestDigest      string         `json:"manifest_digest"`
	RootDigest          string         `json:"root_digest"`
	ManifestGenerations []uint64       `json:"manifest_generations"`
	ChainIntact         bool           `json:"chain_intact"`
	ChunksReferenced    int            `json:"chunks_referenced"`
	ChunksVerified      int            `json:"chunks_verified"`
	Chunks              []V2ChunkCheck `json:"chunks,omitempty"`
	Problems            []string       `json:"problems,omitempty"`
}

// V2Bundle is a verified v2 bundle: the sealed root pointer, current manifest,
// reconstructed durable state, and per-block checks.
type V2Bundle struct {
	Directory string
	Root      V2RootPointer
	Manifest  V2Manifest
	State     DurableState
	Checks    []V2ChunkCheck
	Report    V2VerificationReport
}

// ExportV2 writes the database state as a new generation of the chunked v2
// bundle at bundleDir. Identical blocks already present in the bundle are
// reused; only changed blocks and the new root manifest are written.
func (db *Database) ExportV2(bundleDir string) (*V2ExportReport, error) {
	db.mu.RLock()
	state := db.state.Clone()
	db.mu.RUnlock()
	return WriteV2Generation(bundleDir, state, time.Now().UnixNano())
}

// WriteV2Generation appends a generation built from an explicit durable state.
// It is used by ExportV2 and by the v1-to-v2 migration.
func WriteV2Generation(bundleDir string, state DurableState, createdUnixNS int64) (*V2ExportReport, error) {
	bundleDir = filepath.Clean(bundleDir)
	if bundleDir == "." || bundleDir == string(filepath.Separator) {
		return nil, fmt.Errorf("v2 export needs a bundle directory")
	}
	if err := validateState(state); err != nil {
		return nil, fmt.Errorf("v2 export source state invalid: %w", err)
	}
	if state.Ledger.LastSequence() != state.Sequence {
		return nil, fmt.Errorf("v2 export state sequence %d differs from ledger %d", state.Sequence, state.Ledger.LastSequence())
	}
	if createdUnixNS == 0 {
		createdUnixNS = time.Now().UnixNano()
	}
	if err := os.MkdirAll(v2ManifestsPath(bundleDir), 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(bundleDir, v2ChunksDir), 0o755); err != nil {
		return nil, err
	}

	root, rootExists, err := readV2RootPointer(bundleDir)
	if err != nil {
		return nil, err
	}
	maxGeneration, err := scanV2ManifestGenerations(bundleDir)
	if err != nil {
		return nil, err
	}
	// The root pointer is the commit point of a generation. Number the next
	// generation from it so a manifest left by a crash between manifest write
	// and root update occupies the same slot and is atomically replaced rather
	// than leaving a chain-breaking orphan.
	generation := uint64(1)
	bundleID := ""
	var parentDigest string
	switch {
	case rootExists:
		generation = root.Generation + 1
		bundleID = root.BundleID
		// The root pointer must point at a manifest that actually verifies;
		// otherwise appending would extend a broken chain.
		previous, err := readVerifiedV2Manifest(bundleDir, root.Generation)
		if err != nil {
			return nil, fmt.Errorf("cannot append generation to unverifiable bundle: %w", err)
		}
		parentDigest = previous.ManifestDigest
	case maxGeneration > 0:
		// No root pointer but sealed manifests exist (e.g. root.json was lost):
		// continue the chain from the newest manifest.
		generation = maxGeneration + 1
		previous, err := readVerifiedV2Manifest(bundleDir, maxGeneration)
		if err != nil {
			return nil, fmt.Errorf("cannot append generation to unverifiable bundle: %w", err)
		}
		bundleID = previous.BundleID
		parentDigest = previous.ManifestDigest
	default:
		bundleID, err = newV2BundleID()
		if err != nil {
			return nil, err
		}
		parentDigest = audit.GenesisRoot
	}

	plans, counts, err := buildV2ChunkPlans(state)
	if err != nil {
		return nil, err
	}

	report := &V2ExportReport{
		BundleDirectory: bundleDir, Format: V2FormatManifest, BundleID: bundleID,
		Generation: generation, Sequence: state.Sequence, LastRecordedAt: state.LastRecordedAt,
		ChunksTotal: len(plans), RowChunks: counts.rows, ReceiptChunks: counts.receipts, RequestChunks: counts.requests,
	}
	for _, plan := range plans {
		report.ChunkBytes += int64(len(plan.payload))
		chunkPath := v2ChunkPath(bundleDir, plan.ref.Digest)
		existing, statErr := os.Stat(chunkPath)
		switch {
		case statErr == nil && !existing.IsDir():
			actual, hashErr := hashV2File(chunkPath)
			if hashErr != nil {
				return nil, hashErr
			}
			if actual != plan.ref.Digest {
				return nil, fmt.Errorf("v2 chunk store corruption at %s: file hash %s does not match content digest %s", plan.ref.Digest, actual, plan.ref.Digest)
			}
			report.ChunksReused++
		case os.IsNotExist(statErr):
			if err := writeV2FileAtomic(chunkPath, plan.payload); err != nil {
				return nil, err
			}
			report.ChunksWritten++
			report.NewChunkBytes += int64(len(plan.payload))
		default:
			return nil, fmt.Errorf("stat v2 chunk %s: %w", chunkPath, statErr)
		}
	}

	auditRoot := state.Ledger.Root()
	snapshotDigest, err := audit.SnapshotDigest(state.Rows, auditRoot, state.Sequence)
	if err != nil {
		return nil, err
	}
	manifest := V2Manifest{
		Format: V2FormatManifest, BundleID: bundleID, Generation: generation,
		CreatedUnixNS: createdUnixNS, Sequence: state.Sequence, LastRecordedAt: state.LastRecordedAt,
		AuditRoot: auditRoot, SnapshotDigest: snapshotDigest, ParentDigest: parentDigest,
		Chunks: make([]V2ChunkRef, 0, len(plans)),
	}
	for _, plan := range plans {
		manifest.Chunks = append(manifest.Chunks, plan.ref)
	}
	manifest.ManifestDigest, err = sealV2Manifest(manifest)
	if err != nil {
		return nil, err
	}
	manifestPathRel := filepath.ToSlash(filepath.Join(v2ManifestsDir, v2ManifestFileName(generation)))
	manifestAbs := filepath.Join(bundleDir, filepath.FromSlash(manifestPathRel))
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := writeV2FileAtomic(manifestAbs, append(manifestBytes, '\n')); err != nil {
		return nil, err
	}

	pointer := V2RootPointer{
		Format: V2FormatRoot, BundleID: bundleID, Generation: generation,
		ManifestPath: manifestPathRel, ManifestDigest: manifest.ManifestDigest,
	}
	pointer.RootDigest, err = sealV2RootPointer(pointer)
	if err != nil {
		return nil, err
	}
	rootBytes, err := json.MarshalIndent(pointer, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := writeV2FileAtomic(filepath.Join(bundleDir, v2RootFile), append(rootBytes, '\n')); err != nil {
		return nil, err
	}

	report.ManifestPath = manifestPathRel
	report.ManifestDigest = manifest.ManifestDigest
	report.RootDigest = pointer.RootDigest
	report.AuditRoot = auditRoot
	report.SnapshotDigest = snapshotDigest
	return report, nil
}

type v2ChunkPlan struct {
	ref     V2ChunkRef
	payload []byte
}

type v2ChunkCounts struct {
	rows     int
	receipts int
	requests int
}

// buildV2ChunkPlans partitions the durable state into deterministic content
// blocks: one block per row key, one per ledger receipt, one per request
// record. Refs are emitted in canonical order.
func buildV2ChunkPlans(state DurableState) ([]v2ChunkPlan, v2ChunkCounts, error) {
	var plans []v2ChunkPlan
	var counts v2ChunkCounts

	rowGroups := make(map[string][]temporal.Row)
	var rowKeys []string
	for _, row := range state.Rows {
		if _, seen := rowGroups[row.Key]; !seen {
			rowKeys = append(rowKeys, row.Key)
		}
		rowGroups[row.Key] = append(rowGroups[row.Key], row)
	}
	sort.Strings(rowKeys)
	for _, key := range rowKeys {
		rows := rowGroups[key]
		payload, err := json.Marshal(rows)
		if err != nil {
			return nil, counts, fmt.Errorf("encode rows for key %q: %w", key, err)
		}
		digest := sha256Hex(payload)
		plans = append(plans, v2ChunkPlan{
			ref:     V2ChunkRef{Kind: V2ChunkRows, Digest: digest, Size: len(payload), Key: key, Count: len(rows)},
			payload: payload,
		})
		counts.rows++
	}

	for _, receipt := range state.Ledger.Receipts {
		payload, err := json.Marshal(receipt)
		if err != nil {
			return nil, counts, fmt.Errorf("encode receipt %d: %w", receipt.Sequence, err)
		}
		plans = append(plans, v2ChunkPlan{
			ref:     V2ChunkRef{Kind: V2ChunkReceipt, Digest: sha256Hex(payload), Size: len(payload), Sequence: receipt.Sequence},
			payload: payload,
		})
		counts.receipts++
	}

	requestIDs := make([]string, 0, len(state.Requests))
	for requestID := range state.Requests {
		requestIDs = append(requestIDs, requestID)
	}
	sort.Strings(requestIDs)
	for _, requestID := range requestIDs {
		record := state.Requests[requestID]
		payload, err := json.Marshal(record)
		if err != nil {
			return nil, counts, fmt.Errorf("encode request %q: %w", requestID, err)
		}
		plans = append(plans, v2ChunkPlan{
			ref:     V2ChunkRef{Kind: V2ChunkRequest, Digest: sha256Hex(payload), Size: len(payload), RequestID: requestID},
			payload: payload,
		})
		counts.requests++
	}
	return plans, counts, nil
}

// ReadV2Bundle fully verifies the bundle at bundleDir and reconstructs the
// current root generation's durable state. Any integrity problem is returned
// as an error before any restore can happen.
func ReadV2Bundle(bundleDir string) (*V2Bundle, error) {
	bundleDir = filepath.Clean(bundleDir)
	root, rootPresent, err := readV2RootPointer(bundleDir)
	if err != nil {
		return nil, err
	}
	if !rootPresent {
		return nil, fmt.Errorf("v2 bundle %s is missing %s", bundleDir, v2RootFile)
	}
	generations, tip, err := verifyV2Chain(bundleDir, root)
	if err != nil {
		return nil, err
	}
	bundle, err := reconstructV2Generation(bundleDir, tip)
	if err != nil {
		return nil, err
	}
	if err := validateV2Generation(bundle.State, tip); err != nil {
		return nil, err
	}
	generationList := make([]uint64, 0, len(generations))
	for generation := range generations {
		generationList = append(generationList, generation)
	}
	sort.Slice(generationList, func(i, j int) bool { return generationList[i] < generationList[j] })
	verifiedChunks := 0
	for _, check := range bundle.Checks {
		if check.Present && check.HashMatch && check.Decoded {
			verifiedChunks++
		}
	}
	bundle.Directory = bundleDir
	bundle.Root = root
	bundle.Manifest = tip
	bundle.Report = V2VerificationReport{
		Healthy: true, BundleDirectory: bundleDir, BundleID: tip.BundleID,
		Generation: tip.Generation, Sequence: tip.Sequence, AuditRoot: tip.AuditRoot,
		ManifestDigest: tip.ManifestDigest, RootDigest: root.RootDigest,
		ManifestGenerations: generationList, ChainIntact: true,
		ChunksReferenced: len(tip.Chunks), ChunksVerified: verifiedChunks,
		Chunks: bundle.Checks,
	}
	return bundle, nil
}

// ReadV2Generation verifies and reconstructs one immutable historical
// generation of the bundle. It does not require newer generations to exist.
func ReadV2Generation(bundleDir string, generation uint64) (*V2Bundle, error) {
	bundleDir = filepath.Clean(bundleDir)
	if generation == 0 {
		return nil, fmt.Errorf("v2 generation must be positive")
	}
	manifest, err := readVerifiedV2Manifest(bundleDir, generation)
	if err != nil {
		return nil, err
	}
	if err := verifyV2ChainPrefix(bundleDir, manifest); err != nil {
		return nil, err
	}
	bundle, err := reconstructV2Generation(bundleDir, manifest)
	if err != nil {
		return nil, err
	}
	if err := validateV2Generation(bundle.State, manifest); err != nil {
		return nil, err
	}
	bundle.Directory = bundleDir
	bundle.Manifest = manifest
	bundle.Report = V2VerificationReport{
		Healthy: true, BundleDirectory: bundleDir, BundleID: manifest.BundleID,
		Generation: manifest.Generation, Sequence: manifest.Sequence, AuditRoot: manifest.AuditRoot,
		ManifestDigest: manifest.ManifestDigest, ChainIntact: true,
		ChunksReferenced: len(manifest.Chunks),
	}
	return bundle, nil
}

// VerifyV2Bundle is the fail-closed verification gate used before restore.
func VerifyV2Bundle(bundleDir string) error {
	if _, err := ReadV2Bundle(bundleDir); err != nil {
		return err
	}
	return nil
}

// VerifyV2Export is an alias for VerifyV2Bundle following the v1 naming.
func VerifyV2Export(bundleDir string) error { return VerifyV2Bundle(bundleDir) }

// ReadV2Export is an alias for ReadV2Bundle following the v1 naming.
func ReadV2Export(bundleDir string) (*V2Bundle, error) { return ReadV2Bundle(bundleDir) }

// RestoreV2 verifies a v2 bundle and creates a new database at targetDir from
// the current root generation. It refuses to merge into or overwrite a
// non-empty target, mirroring RestoreExport.
func RestoreV2(bundleDir, targetDir string) (*Database, error) {
	bundle, err := ReadV2Bundle(bundleDir)
	if err != nil {
		return nil, fmt.Errorf("refusing restore: %w", err)
	}
	if entries, err := os.ReadDir(targetDir); err == nil && len(entries) > 0 {
		return nil, fmt.Errorf("restore target %s is not empty", targetDir)
	} else if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return nil, err
	}
	state := bundle.State.Clone()
	if _, err := writeCheckpoint(targetDir, state); err != nil {
		return nil, err
	}
	return Open(targetDir)
}

// RestoreV2Export is an alias for RestoreV2 following the v1 naming.
func RestoreV2Export(bundleDir, targetDir string) (*Database, error) {
	return RestoreV2(bundleDir, targetDir)
}

// MigrateExportV1ToV2 reads a verified intervalbank-export-v1 file and writes
// its exact durable state as the first/next generation of a v2 bundle. The
// v1 file itself remains readable through ReadExport.
func MigrateExportV1ToV2(v1Path, bundleDir string) (*V2ExportReport, error) {
	envelope, err := ReadExport(v1Path)
	if err != nil {
		return nil, fmt.Errorf("migrate v1 export %q to v2: %w", v1Path, err)
	}
	state := DurableState{
		Format:         checkpointFormat,
		Sequence:       envelope.Sequence,
		LastRecordedAt: envelope.LastRecordedAt,
		Rows:           temporal.CloneRows(envelope.Rows),
		Ledger:         *envelope.Ledger.Clone(),
		Requests:       cloneRequests(envelope.Requests),
	}
	return WriteV2Generation(bundleDir, state, time.Now().UnixNano())
}

// MigrateV1ExportToV2 is an alias for MigrateExportV1ToV2.
func MigrateV1ExportToV2(v1Path, bundleDir string) (*V2ExportReport, error) {
	return MigrateExportV1ToV2(v1Path, bundleDir)
}

// MigrateLegacyV1RowsToV2 decodes the original intervalbank-v1 row fixture
// (examples/legacy-v1.json shape), installs it into a throwaway database with
// the same semantics as the load_v1 protocol operation, and exports that
// generation into a v2 bundle.
func MigrateLegacyV1RowsToV2(legacyPath, bundleDir, requestID string) (*V2ExportReport, error) {
	if requestID == "" {
		return nil, fmt.Errorf("legacy v1 migration needs a request id")
	}
	file, err := os.Open(legacyPath)
	if err != nil {
		return nil, err
	}
	rows, err := temporal.DecodeLegacyV1(file, requestID, "legacy-import", 1)
	file.Close()
	if err != nil {
		return nil, fmt.Errorf("decode legacy v1 %q: %w", legacyPath, err)
	}
	tmpDir, err := os.MkdirTemp("", "intervalbank-legacy-v1-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)
	db, err := Open(tmpDir)
	if err != nil {
		return nil, err
	}
	if _, err := db.InstallLegacy(requestID, rows); err != nil {
		return nil, err
	}
	return db.ExportV2(bundleDir)
}

// ---------------------------------------------------------------------------
// Verification internals
// ---------------------------------------------------------------------------

func v2ManifestFileName(generation uint64) string {
	return fmt.Sprintf("%s%0*d%s", v2ManifestPrefix, v2ManifestNumberW, generation, v2ManifestSuffix)
}

func v2ManifestsPath(bundleDir string) string {
	return filepath.Join(bundleDir, v2ManifestsDir)
}

func v2ManifestPath(bundleDir string, generation uint64) string {
	return filepath.Join(v2ManifestsPath(bundleDir), v2ManifestFileName(generation))
}

func v2ChunkPath(bundleDir, digest string) string {
	return filepath.Join(bundleDir, v2ChunksDir, digest[:2], digest+".json")
}

func newV2BundleID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "b-" + hex.EncodeToString(raw[:]), nil
}

func sha256Hex(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func hashV2File(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return sha256Hex(data), nil
}

func sealV2Manifest(manifest V2Manifest) (string, error) {
	copy := manifest
	copy.ManifestDigest = ""
	return audit.RequestDigest(copy)
}

func sealV2RootPointer(pointer V2RootPointer) (string, error) {
	copy := pointer
	copy.RootDigest = ""
	return audit.RequestDigest(copy)
}

func writeV2FileAtomic(path string, payload []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(payload); err != nil {
		file.Close()
		os.Remove(tmp)
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		os.Remove(tmp)
		return err
	}
	if err := file.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

func readV2RootPointer(bundleDir string) (V2RootPointer, bool, error) {
	data, err := os.ReadFile(filepath.Join(bundleDir, v2RootFile))
	if os.IsNotExist(err) {
		return V2RootPointer{}, false, nil
	}
	if err != nil {
		return V2RootPointer{}, false, err
	}
	var pointer V2RootPointer
	if err := json.Unmarshal(data, &pointer); err != nil {
		return V2RootPointer{}, false, fmt.Errorf("decode v2 root pointer: %w", err)
	}
	if pointer.Format != V2FormatRoot {
		return V2RootPointer{}, false, fmt.Errorf("v2 root pointer has format %q, want %s", pointer.Format, V2FormatRoot)
	}
	expected, err := sealV2RootPointer(pointer)
	if err != nil {
		return V2RootPointer{}, false, err
	}
	if expected != pointer.RootDigest {
		return V2RootPointer{}, false, fmt.Errorf("v2 root pointer digest mismatch (stale or spliced root list)")
	}
	if pointer.Generation == 0 || pointer.ManifestPath == "" || pointer.ManifestDigest == "" {
		return V2RootPointer{}, false, fmt.Errorf("v2 root pointer is incomplete")
	}
	return pointer, true, nil
}

// parseV2ManifestFileName returns the generation encoded in a manifest file
// name. Non-conforming names return false.
func parseV2ManifestFileName(name string) (uint64, bool) {
	match := v2ManifestNamePattern.FindStringSubmatch(name)
	if match == nil {
		return 0, false
	}
	generation, err := strconv.ParseUint(match[1], 10, 64)
	if err != nil {
		return 0, false
	}
	return generation, true
}

func scanV2ManifestGenerations(bundleDir string) (uint64, error) {
	entries, err := os.ReadDir(v2ManifestsPath(bundleDir))
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var maximum uint64
	for _, entry := range entries {
		if entry.IsDir() {
			return 0, fmt.Errorf("v2 manifests directory contains unexpected directory %q", entry.Name())
		}
		generation, ok := parseV2ManifestFileName(entry.Name())
		if !ok {
			// Temporary files from an interrupted atomic write are not
			// manifests; anything else is a spliced/foreign entry.
			if strings.HasSuffix(entry.Name(), ".tmp") {
				continue
			}
			return 0, fmt.Errorf("v2 manifests directory contains unrecognized entry %q", entry.Name())
		}
		if generation > maximum {
			maximum = generation
		}
	}
	return maximum, nil
}

// readVerifiedV2Manifest loads one generation manifest and checks its seal and
// filename/generation agreement.
func readVerifiedV2Manifest(bundleDir string, generation uint64) (V2Manifest, error) {
	path := v2ManifestPath(bundleDir, generation)
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return V2Manifest{}, fmt.Errorf("v2 root manifest generation %d is missing (%s)", generation, v2ManifestFileName(generation))
	}
	if err != nil {
		return V2Manifest{}, err
	}
	var manifest V2Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return V2Manifest{}, fmt.Errorf("decode v2 manifest %s: %w", v2ManifestFileName(generation), err)
	}
	if manifest.Format != V2FormatManifest {
		return V2Manifest{}, fmt.Errorf("v2 manifest %s has format %q, want %s", v2ManifestFileName(generation), manifest.Format, V2FormatManifest)
	}
	if manifest.Generation != generation {
		return V2Manifest{}, fmt.Errorf("v2 manifest %s declares generation %d", v2ManifestFileName(generation), manifest.Generation)
	}
	expected, err := sealV2Manifest(manifest)
	if err != nil {
		return V2Manifest{}, err
	}
	if expected != manifest.ManifestDigest {
		return V2Manifest{}, fmt.Errorf("v2 manifest generation %d digest mismatch (block list tampered or stale list spliced)", generation)
	}
	return manifest, nil
}

// verifyV2Chain checks the root pointer binding, the contiguous parent chain
// back to the genesis marker, and that the manifests directory contains
// exactly generations 1..tip (no spliced extra or stale manifest files).
func verifyV2Chain(bundleDir string, root V2RootPointer) (map[uint64]V2Manifest, V2Manifest, error) {
	rel := filepath.Clean(filepath.FromSlash(root.ManifestPath))
	if rel == "." || filepath.IsAbs(rel) || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || rel == ".." {
		return nil, V2Manifest{}, fmt.Errorf("v2 root pointer has unsafe manifest path %q", root.ManifestPath)
	}
	rootManifestAbs := filepath.Join(bundleDir, rel)
	if resolved, err := filepath.Rel(bundleDir, rootManifestAbs); err != nil || strings.HasPrefix(resolved, "..") {
		return nil, V2Manifest{}, fmt.Errorf("v2 root manifest path escapes bundle: %q", root.ManifestPath)
	}
	name := filepath.Base(rel)
	nameGen, nameOK := parseV2ManifestFileName(name)
	if !nameOK || nameGen != root.Generation {
		return nil, V2Manifest{}, fmt.Errorf("v2 root pointer manifest path %q does not match generation %d", root.ManifestPath, root.Generation)
	}

	tip, err := readVerifiedV2Manifest(bundleDir, root.Generation)
	if err != nil {
		return nil, V2Manifest{}, err
	}
	if tip.BundleID != root.BundleID {
		return nil, V2Manifest{}, fmt.Errorf("v2 root pointer bundle %q does not match manifest bundle %q (spliced root list)", root.BundleID, tip.BundleID)
	}
	if tip.ManifestDigest != root.ManifestDigest {
		return nil, V2Manifest{}, fmt.Errorf("v2 root pointer digest does not match current manifest (stale manifest spliced into root)")
	}

	generations := make(map[uint64]V2Manifest, tip.Generation)
	for generation := uint64(1); generation <= tip.Generation; generation++ {
		manifest, err := readVerifiedV2Manifest(bundleDir, generation)
		if err != nil {
			return nil, V2Manifest{}, err
		}
		if manifest.BundleID != tip.BundleID {
			return nil, V2Manifest{}, fmt.Errorf("v2 manifest generation %d belongs to bundle %q, root is %q", generation, manifest.BundleID, tip.BundleID)
		}
		generations[generation] = manifest
	}
	for generation := uint64(2); generation <= tip.Generation; generation++ {
		if generations[generation].ParentDigest != generations[generation-1].ManifestDigest {
			return nil, V2Manifest{}, fmt.Errorf("v2 manifest chain broken at generation %d: parent digest does not match generation %d", generation, generation-1)
		}
	}
	if tip.Generation >= 1 && generations[1].ParentDigest != audit.GenesisRoot {
		return nil, V2Manifest{}, fmt.Errorf("v2 genesis manifest parent digest is not the genesis root marker")
	}

	entries, err := os.ReadDir(v2ManifestsPath(bundleDir))
	if err != nil {
		return nil, V2Manifest{}, err
	}
	seen := make(map[uint64]struct{})
	for _, entry := range entries {
		if entry.IsDir() {
			return nil, V2Manifest{}, fmt.Errorf("v2 manifests directory contains unexpected directory %q", entry.Name())
		}
		generation, ok := parseV2ManifestFileName(entry.Name())
		if !ok {
			if strings.HasSuffix(entry.Name(), ".tmp") {
				continue
			}
			return nil, V2Manifest{}, fmt.Errorf("v2 manifests directory contains unrecognized entry %q (possible spliced manifest)", entry.Name())
		}
		if _, duplicate := seen[generation]; duplicate {
			return nil, V2Manifest{}, fmt.Errorf("v2 manifest generation %d appears more than once", generation)
		}
		seen[generation] = struct{}{}
		if generation > tip.Generation {
			return nil, V2Manifest{}, fmt.Errorf("v2 bundle contains manifest generation %d newer than root generation %d (stale/foreign list splicing)", generation, tip.Generation)
		}
		if _, ok := generations[generation]; !ok {
			return nil, V2Manifest{}, fmt.Errorf("v2 manifest generation %d is not linked from the root chain", generation)
		}
	}
	if len(seen) != int(tip.Generation) {
		return nil, V2Manifest{}, fmt.Errorf("v2 manifest set has %d generations, chain requires %d", len(seen), tip.Generation)
	}
	return generations, tip, nil
}

// verifyV2ChainPrefix checks the parent chain for an explicitly requested
// historical generation without requiring the directory to end there.
func verifyV2ChainPrefix(bundleDir string, tip V2Manifest) error {
	previousDigest := audit.GenesisRoot
	for generation := uint64(1); generation <= tip.Generation; generation++ {
		manifest, err := readVerifiedV2Manifest(bundleDir, generation)
		if err != nil {
			return err
		}
		if manifest.BundleID != tip.BundleID {
			return fmt.Errorf("v2 manifest generation %d belongs to another bundle", generation)
		}
		if manifest.ParentDigest != previousDigest {
			return fmt.Errorf("v2 manifest chain broken at generation %d", generation)
		}
		previousDigest = manifest.ManifestDigest
	}
	return nil
}

// reconstructV2Generation reads and hash-checks every block referenced by the
// manifest and rebuilds the durable state in canonical order.
func reconstructV2Generation(bundleDir string, manifest V2Manifest) (*V2Bundle, error) {
	bundle := &V2Bundle{Checks: make([]V2ChunkCheck, 0, len(manifest.Chunks))}
	state := DurableState{
		Format:         checkpointFormat,
		Sequence:       manifest.Sequence,
		LastRecordedAt: manifest.LastRecordedAt,
		Requests:       make(map[string]RequestRecord),
	}
	var rows []temporal.Row
	var receipts []audit.Receipt
	requestByID := make(map[string]RequestRecord)

	rowRefs := make([]V2ChunkRef, 0)
	receiptRefs := make([]V2ChunkRef, 0)
	requestRefs := make([]V2ChunkRef, 0)
	for _, ref := range manifest.Chunks {
		switch ref.Kind {
		case V2ChunkRows:
			rowRefs = append(rowRefs, ref)
		case V2ChunkReceipt:
			receiptRefs = append(receiptRefs, ref)
		case V2ChunkRequest:
			requestRefs = append(requestRefs, ref)
		default:
			return nil, fmt.Errorf("v2 manifest generation %d references unknown chunk kind %q", manifest.Generation, ref.Kind)
		}
		if !v2DigestPattern.MatchString(ref.Digest) {
			return nil, fmt.Errorf("v2 chunk ref has invalid digest %q", ref.Digest)
		}
	}
	sort.Slice(rowRefs, func(i, j int) bool { return rowRefs[i].Key < rowRefs[j].Key })
	sort.Slice(receiptRefs, func(i, j int) bool { return receiptRefs[i].Sequence < receiptRefs[j].Sequence })
	sort.Slice(requestRefs, func(i, j int) bool { return requestRefs[i].RequestID < requestRefs[j].RequestID })

	seenRowKeys := make(map[string]struct{})
	for _, ref := range rowRefs {
		if ref.Key == "" {
			return nil, fmt.Errorf("v2 rows chunk digest %s has no key", ref.Digest)
		}
		if _, dup := seenRowKeys[ref.Key]; dup {
			return nil, fmt.Errorf("v2 manifest repeats rows chunk for key %q", ref.Key)
		}
		seenRowKeys[ref.Key] = struct{}{}
		check := V2ChunkCheck{Kind: ref.Kind, Key: ref.Key, Digest: ref.Digest, Size: ref.Size}
		payload, err := readVerifiedV2Chunk(bundleDir, manifest.Generation, ref, &check)
		if err != nil {
			return nil, err
		}
		var group []temporal.Row
		if err := json.Unmarshal(payload, &group); err != nil {
			return nil, fmt.Errorf("decode v2 rows chunk for key %q: %w", ref.Key, err)
		}
		if len(group) != ref.Count {
			return nil, fmt.Errorf("v2 rows chunk for key %q has %d rows, manifest declares %d", ref.Key, len(group), ref.Count)
		}
		for _, row := range group {
			if row.Key != ref.Key {
				return nil, fmt.Errorf("v2 rows chunk digest %s contains row for key %q outside partition %q", ref.Digest, row.Key, ref.Key)
			}
		}
		check.Decoded = true
		bundle.Checks = append(bundle.Checks, check)
		rows = append(rows, group...)
	}

	seenSequences := make(map[uint64]struct{})
	for _, ref := range receiptRefs {
		if ref.Sequence == 0 {
			return nil, fmt.Errorf("v2 receipt chunk digest %s has no sequence", ref.Digest)
		}
		if _, dup := seenSequences[ref.Sequence]; dup {
			return nil, fmt.Errorf("v2 manifest repeats receipt chunk sequence %d", ref.Sequence)
		}
		seenSequences[ref.Sequence] = struct{}{}
		check := V2ChunkCheck{Kind: ref.Kind, Sequence: ref.Sequence, Digest: ref.Digest, Size: ref.Size}
		payload, err := readVerifiedV2Chunk(bundleDir, manifest.Generation, ref, &check)
		if err != nil {
			return nil, err
		}
		var receipt audit.Receipt
		if err := json.Unmarshal(payload, &receipt); err != nil {
			return nil, fmt.Errorf("decode v2 receipt chunk sequence %d: %w", ref.Sequence, err)
		}
		if receipt.Sequence != ref.Sequence {
			return nil, fmt.Errorf("v2 receipt chunk digest %s carries sequence %d, manifest declares %d", ref.Digest, receipt.Sequence, ref.Sequence)
		}
		check.Decoded = true
		bundle.Checks = append(bundle.Checks, check)
		receipts = append(receipts, receipt)
	}

	seenRequests := make(map[string]struct{})
	for _, ref := range requestRefs {
		if ref.RequestID == "" {
			return nil, fmt.Errorf("v2 request chunk digest %s has no request id", ref.Digest)
		}
		if _, dup := seenRequests[ref.RequestID]; dup {
			return nil, fmt.Errorf("v2 manifest repeats request chunk %q", ref.RequestID)
		}
		seenRequests[ref.RequestID] = struct{}{}
		check := V2ChunkCheck{Kind: ref.Kind, RequestID: ref.RequestID, Digest: ref.Digest, Size: ref.Size}
		payload, err := readVerifiedV2Chunk(bundleDir, manifest.Generation, ref, &check)
		if err != nil {
			return nil, err
		}
		var record RequestRecord
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, fmt.Errorf("decode v2 request chunk %q: %w", ref.RequestID, err)
		}
		if record.Result.RequestID != ref.RequestID {
			return nil, fmt.Errorf("v2 request chunk digest %s carries request %q, manifest declares %q", ref.Digest, record.Result.RequestID, ref.RequestID)
		}
		check.Decoded = true
		bundle.Checks = append(bundle.Checks, check)
		requestByID[ref.RequestID] = record
	}

	sort.Slice(receipts, func(i, j int) bool { return receipts[i].Sequence < receipts[j].Sequence })
	state.Rows = rows
	state.Ledger = audit.Ledger{Receipts: receipts}
	state.Requests = requestByID
	bundle.State = state
	return bundle, nil
}

// readVerifiedV2Chunk reads a block, proves its presence and content hash,
// and fills the check outcome. A missing block or any hash mismatch is a hard
// error: recovery must never proceed past it.
func readVerifiedV2Chunk(bundleDir string, generation uint64, ref V2ChunkRef, check *V2ChunkCheck) ([]byte, error) {
	path := v2ChunkPath(bundleDir, ref.Digest)
	payload, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, fmt.Errorf("v2 %s block %s is missing (manifest generation %d references digest %s)", ref.Kind, ref.Digest[:12], generation, ref.Digest)
	}
	if err != nil {
		return nil, fmt.Errorf("read v2 block %s: %w", ref.Digest, err)
	}
	check.Present = true
	if len(payload) != ref.Size {
		return nil, fmt.Errorf("v2 block %s size mismatch: file %d bytes, manifest declares %d (wrong block)", ref.Digest[:12], len(payload), ref.Size)
	}
	actual := sha256Hex(payload)
	if actual != ref.Digest {
		check.HashMatch = false
		return nil, fmt.Errorf("v2 block %s digest mismatch: content hash %s does not match manifest %s (wrong or corrupted block)", ref.Digest[:12], actual[:12], ref.Digest)
	}
	check.HashMatch = true
	return payload, nil
}

// validateV2Generation runs the same semantic gates as a v1 export restore:
// row invariants, receipt hash chain, row lineage, request registry, snapshot
// digest, and the independent index comparison.
func validateV2Generation(state DurableState, manifest V2Manifest) error {
	if state.Ledger.Root() != manifest.AuditRoot {
		return fmt.Errorf("v2 manifest audit root %s differs from reconstructed ledger root %s", manifest.AuditRoot, state.Ledger.Root())
	}
	if state.Ledger.LastSequence() != manifest.Sequence || state.Sequence != manifest.Sequence {
		return fmt.Errorf("v2 manifest sequence %d differs from reconstructed state sequence rows=%d ledger=%d", manifest.Sequence, state.Sequence, state.Ledger.LastSequence())
	}
	if err := validateState(state); err != nil {
		return fmt.Errorf("v2 reconstructed state failed validation: %w", err)
	}
	snapshotDigest, err := audit.SnapshotDigest(state.Rows, manifest.AuditRoot, manifest.Sequence)
	if err != nil {
		return err
	}
	if snapshotDigest != manifest.SnapshotDigest {
		return fmt.Errorf("v2 snapshot digest mismatch: manifest %s, recomputed %s", manifest.SnapshotDigest, snapshotDigest)
	}
	idx, err := index.Build(state.Rows, state.Sequence)
	if err != nil {
		return err
	}
	if err := idx.ValidateAgainst(state.Rows); err != nil {
		return err
	}
	return nil
}
