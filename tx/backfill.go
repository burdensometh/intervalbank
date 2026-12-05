package tx

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"intervalbank/audit"
	"intervalbank/index"
	"intervalbank/temporal"
	"intervalbank/write"
)

// Conflict policies for legacy v1 backfill.
const (
	// BackfillPolicyReject rejects the whole import before any batch is
	// journaled when any legacy row shares a double time point
	// (key + overlapping valid interval + overlapping recorded interval) with
	// an existing committed row.
	BackfillPolicyReject = "reject"
	// BackfillPolicySkipKeys excludes every legacy row of a conflicting key
	// (and keys explicitly named "skip" in KeyPolicies) and imports the rest.
	// Existing committed authority is never touched.
	BackfillPolicySkipKeys = "skip_keys"

	DefaultBackfillBatchSize = 256
	MaxBackfillBatchSize     = 100000

	legacyJobStatusInProgress = "in_progress"
	legacyJobStatusCompleted  = "completed"
)

// BackfillRequest is the durable, resumable unit of a v1 history backfill.
// Rows are decoded legacy templates with content-stable IDs; the tx layer
// stamps each committed batch with its own sequence/transaction/request.
type BackfillRequest struct {
	ImportID  string `json:"import_id"`
	RequestID string `json:"request_id"`
	Path      string `json:"path,omitempty"`
	// FileDigest is the sha256 of the raw legacy file bytes. When empty it is
	// derived from the canonical row set. It powers duplicate-file detection
	// across different caller-chosen import identities.
	FileDigest string         `json:"file_digest,omitempty"`
	Rows       []temporal.Row `json:"-"`

	Policy      string            `json:"conflict_policy,omitempty"`
	KeyPolicies map[string]string `json:"key_policies,omitempty"`

	// BatchSize is the number of legacy rows committed per journaled batch.
	BatchSize int `json:"batch_size,omitempty"`
	// RecordedAt optionally anchors the monotonic migration commit clock.
	// Zero means "one after the current ledger's last receipt time". The
	// preserved legacy record times live on the rows, not on this clock.
	RecordedAt int64 `json:"recorded_at,omitempty"`

	// Fault injects the same deterministic interruption points as correct.
	Fault FaultPoint `json:"fault,omitempty"`
	// FaultBatch is the 1-based batch index at which to inject the fault;
	// zero means the first pending batch of this invocation.
	FaultBatch int `json:"fault_batch,omitempty"`

	// MaxBatches stops after this many newly committed batches, returning a
	// resumable progress report without an error. Used by callers that want
	// bounded progress; zero means run to completion.
	MaxBatches int `json:"max_batches,omitempty"`

	// BeforeBatch is an optional test hook invoked before each batch commit.
	BeforeBatch func(batchIndex int, batchRequestID string) error `json:"-"`
}

// Normalize validates and defaults the request.
func (r *BackfillRequest) Normalize() error {
	r.RequestID = strings.TrimSpace(r.RequestID)
	r.ImportID = strings.TrimSpace(r.ImportID)
	if r.RequestID == "" {
		r.RequestID = r.ImportID
	}
	if r.ImportID == "" {
		r.ImportID = r.RequestID
	}
	if r.ImportID == "" {
		return fmt.Errorf("backfill requires request_id or import_id")
	}
	if len(r.Rows) == 0 {
		return fmt.Errorf("legacy backfill contains no rows")
	}
	policy, err := NormalizeBackfillPolicy(r.Policy)
	if err != nil {
		return err
	}
	r.Policy = policy
	for key, value := range r.KeyPolicies {
		normalized, err := NormalizeKeyPolicy(value)
		if err != nil {
			return fmt.Errorf("key policy for %q: %w", key, err)
		}
		r.KeyPolicies[key] = normalized
	}
	if r.BatchSize == 0 {
		r.BatchSize = DefaultBackfillBatchSize
	}
	if r.BatchSize < 1 || r.BatchSize > MaxBackfillBatchSize {
		return fmt.Errorf("batch_size must be between 1 and %d", MaxBackfillBatchSize)
	}
	if r.Fault != FaultNone && r.Fault != FaultAfterPrepare && r.Fault != FaultAfterCommitMarker {
		return fmt.Errorf("unknown fault point %q", r.Fault)
	}
	if r.FaultBatch < 0 {
		return fmt.Errorf("fault_batch must be non-negative")
	}
	if r.MaxBatches < 0 {
		return fmt.Errorf("max_batches must be non-negative")
	}
	return nil
}

// NormalizeBackfillPolicy accepts the documented policy names and common
// aliases used by JSON-lines clients.
func NormalizeBackfillPolicy(policy string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "", BackfillPolicyReject, "fail", "abort", "all_or_nothing", "whole_batch":
		return BackfillPolicyReject, nil
	case BackfillPolicySkipKeys, "skip", "skip_key", "skip-keys", "skip-key", "per_key", "per-key", "ignore":
		return BackfillPolicySkipKeys, nil
	default:
		return "", fmt.Errorf("unknown conflict policy %q (want %q or %q)", policy, BackfillPolicyReject, BackfillPolicySkipKeys)
	}
}

// NormalizeKeyPolicy validates one caller-supplied per-key decision.
func NormalizeKeyPolicy(policy string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "", BackfillPolicyReject, "fail":
		return BackfillPolicyReject, nil
	case BackfillPolicySkipKeys, "skip", "skip_key", "skip-keys":
		return BackfillPolicySkipKeys, nil
	default:
		return "", fmt.Errorf("unknown per-key policy %q (want reject or skip)", policy)
	}
}

// LegacyConflict describes one shared double-time point region between a
// backfilled row and an existing committed row.
type LegacyConflict struct {
	Key              string             `json:"key"`
	Kind             string             `json:"kind"`
	LegacyRowID      string             `json:"legacy_row_id"`
	LegacyValid      temporal.Interval  `json:"legacy_valid"`
	LegacyRecorded   temporal.Interval  `json:"legacy_recorded"`
	ExistingRowID    string             `json:"existing_row_id,omitempty"`
	ExistingValid    temporal.Interval  `json:"existing_valid,omitempty"`
	ExistingRecorded temporal.Interval  `json:"existing_recorded,omitempty"`
	OverlapValid     *temporal.Interval `json:"overlap_valid,omitempty"`
	OverlapRecorded  *temporal.Interval `json:"overlap_recorded,omitempty"`
	Detail           string             `json:"detail,omitempty"`
}

// LegacyConflictError is returned when the reject policy (or an explicit
// per-key reject) blocks a backfill. It carries the full deterministic
// conflict set so callers can implement their own resolution.
type LegacyConflictError struct {
	Conflicts []LegacyConflict `json:"conflicts"`
	Runtime   bool             `json:"runtime,omitempty"`
}

func (e *LegacyConflictError) Error() string {
	scope := "preflight"
	if e.Runtime {
		scope = "runtime"
	}
	if len(e.Conflicts) == 0 {
		return fmt.Sprintf("legacy backfill rejected (%s conflict)", scope)
	}
	first := e.Conflicts[0]
	return fmt.Sprintf("legacy backfill rejected: %d double-time conflict(s) at %s; first key=%q legacy_row=%s existing_row=%s",
		len(e.Conflicts), scope, first.Key, first.LegacyRowID, first.ExistingRowID)
}

// LegacySkippedKey records a key excluded from an import under the skip policy.
type LegacySkippedKey struct {
	Key       string           `json:"key"`
	Reason    string           `json:"reason"`
	Rows      int              `json:"rows"`
	Conflicts []LegacyConflict `json:"conflicts,omitempty"`
}

// LegacyImportJob is the durable progress record for one import identity. It
// is embedded in DurableState and therefore replicated by every committed
// journal frame and checkpoint.
type LegacyImportJob struct {
	ImportID    string             `json:"import_id"`
	RequestID   string             `json:"request_id"`
	Path        string             `json:"path,omitempty"`
	FileDigest  string             `json:"file_digest,omitempty"`
	Policy      string             `json:"conflict_policy"`
	KeyPolicies map[string]string  `json:"key_policies,omitempty"`
	BatchSize   int                `json:"batch_size"`
	ClockBase   int64              `json:"clock_base"`
	TotalRows   int                `json:"total_rows"`
	BatchCount  int                `json:"batch_count"`
	Completed   int                `json:"completed_batches"`
	Status      string             `json:"status"`
	SkippedKeys []LegacySkippedKey `json:"skipped_keys,omitempty"`
	CreatedAtNS int64              `json:"created_at_unix_ns,omitempty"`
	UpdatedAtNS int64              `json:"updated_at_unix_ns,omitempty"`
}

// BackfillBatchResult is the per-batch receipt summary returned to callers.
type BackfillBatchResult struct {
	Batch     int    `json:"batch"`
	RequestID string `json:"request_id"`
	Sequence  uint64 `json:"sequence"`
	AuditRoot string `json:"audit_root"`
	Rows      int    `json:"rows"`
	Replayed  bool   `json:"replayed,omitempty"`
}

// BackfillReport is the protocol/API result of a backfill invocation.
type BackfillReport struct {
	Mode             string                `json:"mode"`
	ImportID         string                `json:"import_id"`
	RequestID        string                `json:"request_id"`
	Path             string                `json:"path,omitempty"`
	FileDigest       string                `json:"file_digest,omitempty"`
	TotalRows        int                   `json:"total_rows"`
	AcceptedRows     int                   `json:"accepted_rows"`
	ImportedRows     int                   `json:"imported_rows"`
	SkippedRows      int                   `json:"skipped_rows"`
	Policy           string                `json:"conflict_policy"`
	BatchSize        int                   `json:"batch_size"`
	TotalBatches     int                   `json:"total_batches"`
	CompletedBatches int                   `json:"completed_batches"`
	Sequences        []uint64              `json:"sequences"`
	AuditRoot        string                `json:"audit_root"`
	Status           string                `json:"status"`
	Resumed          bool                  `json:"resumed,omitempty"`
	Replayed         bool                  `json:"replayed,omitempty"`
	Interrupted      bool                  `json:"interrupted,omitempty"`
	StoppedAfter     int                   `json:"stopped_after_batches,omitempty"`
	Conflicts        []LegacyConflict      `json:"conflicts,omitempty"`
	SkippedKeys      []LegacySkippedKey    `json:"skipped_keys,omitempty"`
	BatchResults     []BackfillBatchResult `json:"batch_results,omitempty"`
}

// BackfillLegacy validates, conflict-checks, batches and durably commits a
// legacy v1 row set into the database. The operation is resumable: repeating
// it with the same import identity (or the same file digest) continues from
// committed batches and never duplicates rows or breaks the receipt chain.
func (db *Database) BackfillLegacy(request BackfillRequest) (BackfillReport, error) {
	if err := request.Normalize(); err != nil {
		return BackfillReport{}, err
	}
	digest := request.FileDigest
	if digest == "" {
		sum, err := audit.RequestDigest(struct {
			Rows []temporal.Row `json:"rows"`
		}{Rows: request.Rows})
		if err != nil {
			return BackfillReport{}, err
		}
		digest = sum
	}

	db.mu.RLock()
	state := db.state.Clone()
	db.mu.RUnlock()

	report := BackfillReport{
		Mode: "legacy_v1_backfill", ImportID: request.ImportID, RequestID: request.RequestID,
		Path: request.Path, FileDigest: digest, TotalRows: len(request.Rows),
		Policy: request.Policy, BatchSize: request.BatchSize, Sequences: []uint64{},
		BatchResults: []BackfillBatchResult{},
	}

	job, resumed, err := findOrCreateImportJob(&request, digest, state)
	if err != nil {
		return report, err
	}
	report.Resumed = resumed
	if job != nil {
		report.ImportID = job.ImportID
		report.RequestID = job.RequestID
		report.Policy = job.Policy
		report.BatchSize = job.BatchSize
		report.SkippedKeys = append([]LegacySkippedKey(nil), job.SkippedKeys...)
	}

	accepted := selectAcceptedRows(request.Rows, job)
	report.AcceptedRows = len(accepted)
	report.SkippedRows = len(request.Rows) - len(accepted)

	if job == nil {
		// Brand-new import: validate the file's own bitemporal uniqueness
		// before any conflict policy decision or durable write.
		templates := cloneTemplateRows(request.Rows, request.RequestID)
		if err := write.ValidateRows(templates); err != nil {
			return report, fmt.Errorf("legacy file fails bitemporal validation: %w", err)
		}
		conflicts := DetectLegacyConflicts(request.Rows, state.Rows)
		report.Conflicts = conflicts
		planned, skippedKeys, fatal := classifyBackfillKeys(request.Rows, conflicts, request.Policy, request.KeyPolicies)
		report.SkippedKeys = skippedKeys
		if len(fatal) > 0 {
			report.Status = "rejected"
			return report, &LegacyConflictError{Conflicts: fatal}
		}
		// The classified set (keys removed per policy) is what gets chunked
		// and committed; the earlier accepted value only covered resume.
		accepted = planned
		report.AcceptedRows = len(accepted)
		report.SkippedRows = len(request.Rows) - len(accepted)
		clockBase := request.RecordedAt
		if clockBase == 0 {
			clockBase = 1
			if len(state.Ledger.Receipts) > 0 {
				clockBase = state.Ledger.Receipts[len(state.Ledger.Receipts)-1].RecordedAt + 1
			}
		} else if len(state.Ledger.Receipts) > 0 && clockBase <= state.Ledger.Receipts[len(state.Ledger.Receipts)-1].RecordedAt {
			return report, fmt.Errorf("backfill clock recorded_at %d must be after the last receipt time %d",
				clockBase, state.Ledger.Receipts[len(state.Ledger.Receipts)-1].RecordedAt)
		}
		chunks := chunkLegacyRows(planned, request.BatchSize)
		job = &LegacyImportJob{
			ImportID: request.ImportID, RequestID: request.RequestID, Path: request.Path,
			FileDigest: digest, Policy: request.Policy, KeyPolicies: cloneStringMap(request.KeyPolicies),
			BatchSize: request.BatchSize, ClockBase: clockBase, TotalRows: len(request.Rows),
			BatchCount: len(chunks), Status: legacyJobStatusInProgress, SkippedKeys: skippedKeys,
			CreatedAtNS: time.Now().UnixNano(), UpdatedAtNS: time.Now().UnixNano(),
		}
		report.TotalBatches = job.BatchCount
		if len(chunks) == 0 {
			job.Status = legacyJobStatusCompleted
			job.Completed = 0
			if err := db.saveLegacyJobMarker(job); err != nil {
				return report, err
			}
			report.Status = legacyJobStatusCompleted
			report.AuditRoot = state.Ledger.Root()
			report.CompletedBatches = 0
			report.Replayed = false
			return report, nil
		}
	} else {
		report.TotalBatches = job.BatchCount
	}

	chunks := chunkLegacyRows(accepted, job.BatchSize)
	if len(chunks) != job.BatchCount {
		// Defensive: stored classification must reproduce the same plan.
		return report, fmt.Errorf("backfill progress plan mismatch: stored %d batches, reconstructed %d", job.BatchCount, len(chunks))
	}

	newCommits := 0
	for index, chunk := range chunks {
		batchID := batchRequestID(job.ImportID, index)
		if prior, ok := state.Requests[batchID]; ok {
			result := prior.Result.Clone()
			result.Replayed = true
			report.BatchResults = append(report.BatchResults, BackfillBatchResult{
				Batch: index, RequestID: batchID, Sequence: result.Sequence,
				AuditRoot: result.AuditRoot, Rows: len(chunk), Replayed: true,
			})
			report.Sequences = append(report.Sequences, result.Sequence)
			report.CompletedBatches++
			report.ImportedRows += len(chunk)
			continue
		}

		if request.BeforeBatch != nil {
			if err := request.BeforeBatch(index, batchID); err != nil {
				return report, err
			}
		}

		faultHere := request.Fault != FaultNone &&
			(request.FaultBatch == 0 || request.FaultBatch == index+1)
		fault := FaultNone
		if faultHere {
			fault = request.Fault
		}
		clockHint := job.ClockBase + int64(index)
		updatedJob, result, interrupted, err := db.commitBackfillBatch(job, index, batchID, chunk, clockHint, fault)
		if interrupted {
			// The fault is the deterministic interruption contract: the error
			// is returned to the caller, while the report carries the progress
			// durable before this batch. A post-commit-marker fault is recovered
			// by reopen; a post-prepare fault is discarded and redone.
			report.Interrupted = true
			report.Status = legacyJobStatusInProgress
			report.CompletedBatches = job.Completed
			report.AuditRoot = result.AuditRoot
			report.BatchResults = append(report.BatchResults, BackfillBatchResult{
				Batch: index, RequestID: batchID, Sequence: result.Sequence,
				AuditRoot: result.AuditRoot, Rows: len(chunk),
			})
			return report, err
		}
		if err != nil {
			report.Status = legacyJobStatusInProgress
			report.CompletedBatches = job.Completed
			report.AuditRoot = db.currentRoot()
			return report, err
		}
		if !result.Replayed {
			job = updatedJob
			newCommits++
			report.CompletedBatches = job.Completed
		}
		report.BatchResults = append(report.BatchResults, BackfillBatchResult{
			Batch: index, RequestID: batchID, Sequence: result.Sequence,
			AuditRoot: result.AuditRoot, Rows: len(chunk), Replayed: result.Replayed,
		})
		report.Sequences = append(report.Sequences, result.Sequence)
		report.ImportedRows += len(chunk)

		if request.MaxBatches > 0 && newCommits >= request.MaxBatches {
			report.Status = legacyJobStatusInProgress
			report.StoppedAfter = newCommits
			report.AuditRoot = db.currentRoot()
			return report, nil
		}
	}

	report.Status = legacyJobStatusCompleted
	report.AuditRoot = db.currentRoot()
	if newCommits == 0 {
		report.Replayed = true
		report.Status = legacyJobStatusCompleted
	}
	return report, nil
}

// findOrCreateImportJob resolves the durable job for this invocation. It
// returns a nil job when no prior record exists (caller plans a new one).
// A same-file digest found under a different import identity is adopted so
// duplicate files never start a second import.
func findOrCreateImportJob(request *BackfillRequest, digest string, state DurableState) (*LegacyImportJob, bool, error) {
	if existing, ok := state.LegacyImports[request.ImportID]; ok {
		job := cloneImportJob(&existing)
		if digest != "" && job.FileDigest != "" && job.FileDigest != digest {
			return nil, false, fmt.Errorf("import_id %q was already used for a different legacy file (digest %s vs %s)",
				request.ImportID, job.FileDigest, digest)
		}
		return &job, true, nil
	}
	if digest != "" {
		for _, existing := range state.LegacyImports {
			if existing.FileDigest == digest {
				job := cloneImportJob(&existing)
				return &job, true, nil
			}
		}
	}
	return nil, false, nil
}

// selectAcceptedRows reconstructs the deterministic accepted row set for a
// resumed/adopted job by excluding every key recorded as skipped.
func selectAcceptedRows(rows []temporal.Row, job *LegacyImportJob) []temporal.Row {
	if job == nil {
		return rows
	}
	skipped := make(map[string]struct{}, len(job.SkippedKeys))
	for _, key := range job.SkippedKeys {
		skipped[key.Key] = struct{}{}
	}
	if len(skipped) == 0 {
		return rows
	}
	out := make([]temporal.Row, 0, len(rows))
	for _, row := range rows {
		if _, ok := skipped[row.Key]; ok {
			continue
		}
		out = append(out, row)
	}
	return out
}

// DetectLegacyConflicts returns every pairwise shared double-time region
// between candidate legacy rows and committed rows of the same key.
func DetectLegacyConflicts(candidates []temporal.Row, existing []temporal.Row) []LegacyConflict {
	var conflicts []LegacyConflict
	for _, candidate := range candidates {
		for _, current := range existing {
			if candidate.Key != current.Key {
				continue
			}
			if candidate.ID == current.ID {
				conflicts = append(conflicts, LegacyConflict{
					Key: candidate.Key, Kind: "duplicate_row_id",
					LegacyRowID: candidate.ID, LegacyValid: candidate.Valid, LegacyRecorded: candidate.Recorded,
					ExistingRowID: current.ID, ExistingValid: current.Valid, ExistingRecorded: current.Recorded,
					Detail: "legacy row identity already exists in the committed snapshot",
				})
				continue
			}
			overlapValid, validOverlap := candidate.Valid.Intersection(current.Valid)
			overlapRecorded, recordedOverlap := candidate.Recorded.Intersection(current.Recorded)
			if validOverlap && recordedOverlap {
				v := overlapValid
				r := overlapRecorded
				conflicts = append(conflicts, LegacyConflict{
					Key: candidate.Key, Kind: "double_time_overlap",
					LegacyRowID: candidate.ID, LegacyValid: candidate.Valid, LegacyRecorded: candidate.Recorded,
					ExistingRowID: current.ID, ExistingValid: current.Valid, ExistingRecorded: current.Recorded,
					OverlapValid: &v, OverlapRecorded: &r,
					Detail: fmt.Sprintf("legacy row and committed row %s are simultaneously authoritative over a shared valid and recorded interval", current.ID),
				})
			}
		}
	}
	sort.SliceStable(conflicts, func(i, j int) bool {
		if conflicts[i].Key != conflicts[j].Key {
			return conflicts[i].Key < conflicts[j].Key
		}
		if conflicts[i].LegacyRowID != conflicts[j].LegacyRowID {
			return conflicts[i].LegacyRowID < conflicts[j].LegacyRowID
		}
		return conflicts[i].ExistingRowID < conflicts[j].ExistingRowID
	})
	return conflicts
}

// classifyBackfillKeys applies the global policy and explicit per-key
// decisions, returning accepted rows, per-key skip records and fatal
// conflicts (for reject decisions).
func classifyBackfillKeys(rows []temporal.Row, conflicts []LegacyConflict, policy string, keyPolicies map[string]string) ([]temporal.Row, []LegacySkippedKey, []LegacyConflict) {
	conflictsByKey := make(map[string][]LegacyConflict)
	rowsByKey := make(map[string]int)
	for _, row := range rows {
		rowsByKey[row.Key]++
	}
	for _, conflict := range conflicts {
		conflictsByKey[conflict.Key] = append(conflictsByKey[conflict.Key], conflict)
	}
	skipReason := make(map[string]string)
	var fatal []LegacyConflict

	for key, keyConflicts := range conflictsByKey {
		decision := strings.ToLower(strings.TrimSpace(keyPolicies[key]))
		switch decision {
		case BackfillPolicySkipKeys:
			skipReason[key] = "explicit_policy"
		case BackfillPolicyReject:
			fatal = append(fatal, keyConflicts...)
		default:
			if policy == BackfillPolicySkipKeys {
				skipReason[key] = "conflict"
			} else {
				fatal = append(fatal, keyConflicts...)
			}
		}
	}
	for key, decision := range keyPolicies {
		if strings.EqualFold(strings.TrimSpace(decision), BackfillPolicySkipKeys) {
			if _, exists := skipReason[key]; !exists {
				skipReason[key] = "explicit_policy"
			}
		}
	}

	accepted := make([]temporal.Row, 0, len(rows))
	for _, row := range rows {
		if _, skipped := skipReason[row.Key]; skipped {
			continue
		}
		accepted = append(accepted, row)
	}

	skippedKeys := make([]LegacySkippedKey, 0, len(skipReason))
	for key, reason := range skipReason {
		record := LegacySkippedKey{Key: key, Reason: reason, Rows: rowsByKey[key]}
		if keyConflicts, ok := conflictsByKey[key]; ok {
			record.Conflicts = append([]LegacyConflict(nil), keyConflicts...)
		}
		skippedKeys = append(skippedKeys, record)
	}
	sort.Slice(skippedKeys, func(i, j int) bool { return skippedKeys[i].Key < skippedKeys[j].Key })
	sort.SliceStable(fatal, func(i, j int) bool {
		if fatal[i].Key != fatal[j].Key {
			return fatal[i].Key < fatal[j].Key
		}
		if fatal[i].LegacyRowID != fatal[j].LegacyRowID {
			return fatal[i].LegacyRowID < fatal[j].LegacyRowID
		}
		return fatal[i].ExistingRowID < fatal[j].ExistingRowID
	})
	return accepted, skippedKeys, fatal
}

func chunkLegacyRows(rows []temporal.Row, size int) [][]temporal.Row {
	if size <= 0 {
		size = DefaultBackfillBatchSize
	}
	var chunks [][]temporal.Row
	for start := 0; start < len(rows); start += size {
		end := start + size
		if end > len(rows) {
			end = len(rows)
		}
		chunks = append(chunks, rows[start:end])
	}
	return chunks
}

func batchRequestID(importID string, index int) string {
	return fmt.Sprintf("%s#batch-%06d", importID, index)
}

func cloneTemplateRows(rows []temporal.Row, requestID string) []temporal.Row {
	out := make([]temporal.Row, len(rows))
	for idx, row := range rows {
		clone := row.Clone()
		// Validation requires full row identity; these templates are only used
		// for preflight shape/uniqueness checks. commitBackfillBatch re-stamps
		// every persisted row with the real batch identity.
		clone.RequestID = requestID
		if clone.Transaction == "" {
			clone.Transaction = "legacy-backfill-template"
		}
		out[idx] = clone
	}
	return out
}

// commitBackfillBatch durably commits one chunk as a single journaled receipt.
// It mirrors Database.Commit's prepare/commit/fault protocol and its state
// swap discipline. On an injected post-commit fault the marker is durable but
// the in-memory state is not swapped, exactly like the correct path; reopening
// recovers the frame and the next resume skips the batch via the request
// registry.
func (db *Database) commitBackfillBatch(job *LegacyImportJob, batchIndex int, batchRequestID string, chunk []temporal.Row, clockHint int64, fault FaultPoint) (*LegacyImportJob, Result, bool, error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	state := db.state
	if prior, exists := state.Requests[batchRequestID]; exists {
		// Defensive idempotent path (the orchestrator normally skips batches
		// already present in its recovered snapshot). Never append a second
		// frame for a committed batch.
		replayed := prior.Result.Clone()
		replayed.Replayed = true
		return job, replayed, false, nil
	}

	sequence := state.Sequence + 1
	clockAt := clockHint
	if len(state.Ledger.Receipts) > 0 {
		lastTime := state.Ledger.Receipts[len(state.Ledger.Receipts)-1].RecordedAt
		if clockAt <= lastTime {
			clockAt = lastTime + 1
		}
	}

	rowIDs := make([]string, 0, len(chunk))
	for _, row := range chunk {
		rowIDs = append(rowIDs, row.ID)
	}
	digest, err := audit.RequestDigest(struct {
		RequestID  string   `json:"request_id"`
		RecordedAt int64    `json:"recorded_at"`
		RowIDs     []string `json:"row_ids"`
	}{RequestID: batchRequestID, RecordedAt: clockAt, RowIDs: rowIDs})
	if err != nil {
		return job, Result{}, false, err
	}
	transaction := transactionID(sequence, batchRequestID, digest)

	stamped := make([]temporal.Row, 0, len(chunk))
	for _, template := range chunk {
		row := template.Clone()
		row.Sequence = sequence
		row.Transaction = transaction
		row.RequestID = batchRequestID
		// Recorded interval and valid interval are the preserved legacy ones.
		stamped = append(stamped, row)
	}

	if conflicts := DetectLegacyConflicts(stamped, state.Rows); len(conflicts) > 0 {
		return job, Result{}, false, &LegacyConflictError{Conflicts: conflicts, Runtime: true}
	}
	nextRows := append(temporal.CloneRows(state.Rows), stamped...)
	if err := write.ValidateRows(nextRows); err != nil {
		return job, Result{}, false, err
	}

	changes := backfillChanges(stamped)
	receipt, err := audit.BuildReceipt(
		state.Ledger.Root(), sequence, transaction, batchRequestID, digest, clockAt,
		changes, len(nextRows), false,
		audit.WithReceiptKind(audit.ReceiptKindLegacyBackfill, job.ImportID),
	)
	if err != nil {
		return job, Result{}, false, err
	}
	ledger := state.Ledger.Clone()
	if err := ledger.Append(receipt); err != nil {
		return job, Result{}, false, err
	}
	result := Result{
		Sequence: sequence, Transaction: transaction, RequestID: batchRequestID,
		RequestDigest: digest, RecordedAt: clockAt, AuditRoot: receipt.Root,
		Changes: changes, RowCount: len(nextRows),
	}

	nextJob := cloneImportJob(job)
	nextJob.Completed++
	nextJob.UpdatedAtNS = time.Now().UnixNano()
	if nextJob.Completed >= nextJob.BatchCount {
		nextJob.Status = legacyJobStatusCompleted
	} else {
		nextJob.Status = legacyJobStatusInProgress
	}

	next := DurableState{
		Format: checkpointFormat, Sequence: sequence, LastRecordedAt: clockAt,
		Rows: nextRows, Ledger: *ledger, Requests: cloneRequests(state.Requests),
		LegacyImports: cloneLegacyImportJobs(state.LegacyImports),
	}
	next.Requests[batchRequestID] = RequestRecord{Digest: digest, Result: result.Clone()}
	if next.LegacyImports == nil {
		next.LegacyImports = make(map[string]LegacyImportJob)
	}
	next.LegacyImports[nextJob.ImportID] = nextJob
	if err := validateState(next); err != nil {
		return job, Result{}, false, err
	}
	if findings := audit.CheckConsistency(next.Rows, &next.Ledger); !findings.Healthy {
		return job, Result{}, false, fmt.Errorf("backfill batch %d violates audit consistency: %s",
			batchIndex, findings.Findings[0].Description)
	}

	prepareHash, err := db.journal.appendPrepare(transaction, sequence, next, result)
	if err != nil {
		return job, Result{}, false, err
	}
	if fault == FaultAfterPrepare {
		return &nextJob, result, true, fmt.Errorf("injected interruption at %s", fault)
	}
	if err := db.journal.appendCommit(transaction, sequence, prepareHash); err != nil {
		return job, Result{}, false, err
	}
	if fault == FaultAfterCommitMarker {
		// Mirror Database.Commit: the commit marker is durable, but the
		// in-memory swap is skipped so a reopen performs recovery.
		return &nextJob, result, true, fmt.Errorf("injected interruption at %s", fault)
	}

	idx, err := index.Build(next.Rows, next.Sequence)
	if err != nil {
		return job, Result{}, false, err
	}
	db.state = next
	db.index = idx
	return &nextJob, result.Clone(), false, nil
}

// saveLegacyJobMarker durably records a job that imported zero rows (every key
// was skipped) via an atomic checkpoint, so duplicate files resolve as
// already-handled rather than re-running classification.
func (db *Database) saveLegacyJobMarker(job *LegacyImportJob) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	next := db.state.Clone()
	if next.LegacyImports == nil {
		next.LegacyImports = make(map[string]LegacyImportJob)
	}
	stored := cloneImportJob(job)
	next.LegacyImports[stored.ImportID] = stored
	db.state = next
	if _, err := writeCheckpoint(db.dir, next); err != nil {
		return err
	}
	return nil
}

func (db *Database) currentRoot() string {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.state.Ledger.Root()
}

func backfillChanges(rows []temporal.Row) []audit.Change {
	byKey := make(map[string]*audit.Change)
	keys := make([]string, 0)
	for _, row := range rows {
		change, exists := byKey[row.Key]
		if !exists {
			change = &audit.Change{
				Key: row.Key, ValidFrom: row.Valid.From, ValidTo: row.Valid.To,
				Reason: "legacy-v1-backfill",
			}
			byKey[row.Key] = change
			keys = append(keys, row.Key)
		}
		change.Created = append(change.Created, row.ID)
		if row.Valid.From < change.ValidFrom {
			change.ValidFrom = row.Valid.From
		}
		if row.Valid.To.Compare(change.ValidTo) > 0 {
			change.ValidTo = row.Valid.To
		}
	}
	sort.Strings(keys)
	changes := make([]audit.Change, 0, len(keys))
	for _, key := range keys {
		change := byKey[key]
		sort.Strings(change.Created)
		changes = append(changes, *change)
	}
	return changes
}

func cloneStringMap(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}

func cloneImportJob(job *LegacyImportJob) LegacyImportJob {
	out := *job
	out.KeyPolicies = cloneStringMap(job.KeyPolicies)
	out.SkippedKeys = make([]LegacySkippedKey, len(job.SkippedKeys))
	for idx, skipped := range job.SkippedKeys {
		out.SkippedKeys[idx] = skipped
		out.SkippedKeys[idx].Conflicts = append([]LegacyConflict(nil), skipped.Conflicts...)
	}
	return out
}

func cloneLegacyImportJobs(jobs map[string]LegacyImportJob) map[string]LegacyImportJob {
	if jobs == nil {
		return nil
	}
	out := make(map[string]LegacyImportJob, len(jobs))
	for key, job := range jobs {
		out[key] = cloneImportJob(&job)
	}
	return out
}
