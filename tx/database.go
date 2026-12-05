package tx

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"

	"intervalbank/audit"
	"intervalbank/index"
	"intervalbank/query"
	"intervalbank/temporal"
	"intervalbank/write"
)

type Database struct {
	mu      sync.RWMutex
	dir     string
	journal *journal
	state   DurableState
	index   *index.Index
	// testHook runs after optimistic candidates are captured and before the
	// exclusive generation re-check. Tests use it to force an intervening
	// commit deterministically; production leaves it nil.
	testHook func()
}

func Open(directory string) (*Database, error) {
	journal, err := openJournal(directory)
	if err != nil {
		return nil, err
	}
	state, _, err := readCheckpoint(directory)
	if err != nil {
		return nil, err
	}
	frames, err := journal.recover(state.Sequence)
	if err != nil {
		return nil, err
	}
	for _, frame := range frames {
		if frame.Sequence != state.Sequence+1 {
			return nil, fmt.Errorf("journal recovery expected sequence %d, found %d", state.Sequence+1, frame.Sequence)
		}
		if frame.State == nil || frame.Result == nil {
			return nil, fmt.Errorf("committed frame %d is incomplete", frame.Sequence)
		}
		state = frame.State.Clone()
	}
	if state.Requests == nil {
		state.Requests = make(map[string]RequestRecord)
	}
	if state.Format == "" {
		state.Format = checkpointFormat
	}
	if err := validateState(state); err != nil {
		return nil, fmt.Errorf("recover state: %w", err)
	}
	idx, err := index.Build(state.Rows, state.Sequence)
	if err != nil {
		return nil, err
	}
	return &Database{dir: directory, journal: journal, state: state, index: idx}, nil
}

// maxOptimisticAttempts bounds how often a commit will plan against a
// read-locked index generation and retry when another writer advances it.
// After the bound is exhausted the whole group is planned again while holding
// the exclusive lock, which guarantees that a stale candidate set is never
// published.
const maxOptimisticAttempts = 4

// errStaleGeneration signals that the candidate set changed between planning
// and publication. It is internal: the caller either retries or falls back to
// serialized planning, so stale candidates can never reach the journal.
var errStaleGeneration = fmt.Errorf("candidate generation changed before commit")

func (db *Database) Commit(request GroupRequest) (Result, error) {
	if err := request.Validate(); err != nil {
		return Result{}, err
	}
	digestRequest := request
	digestRequest.Fault = FaultNone
	digest, err := audit.RequestDigest(digestRequest)
	if err != nil {
		return Result{}, err
	}
	// Fast path: gather only the current rows for the affected keys through the
	// index, then plan while other readers may proceed. The resulting state is
	// discarded unless the index generation is still current at publication.
	for attempt := 0; attempt < maxOptimisticAttempts; attempt++ {
		result, err := db.commitOptimistic(request, digest)
		if err != errStaleGeneration {
			return result, err
		}
	}
	// The write set is hot. Recompute the entire group under the exclusive lock
	// from freshly read index candidates; the fallback is slower, but correctness
	// never depends on the discarded plans.
	return db.commitSerialized(request, digest)
}

// commitOptimistic plans from a read-locked snapshot and then rechecks the
// index generation immediately before journaling. Any advance of the sequence
// or index version invalidates every candidate and the whole group is retried.
func (db *Database) commitOptimistic(request GroupRequest, digest string) (Result, error) {
	db.mu.RLock()
	if prior, exists := db.state.Requests[request.RequestID]; exists {
		db.mu.RUnlock()
		if prior.Digest != digest {
			return Result{}, fmt.Errorf("request_id %q was already used for different input", request.RequestID)
		}
		result := prior.Result.Clone()
		result.Replayed = true
		return result, nil
	}
	sequence := db.state.Sequence
	lastRecordedAt := db.state.LastRecordedAt
	generation := db.index.Version()
	if request.ExpectedSeq != nil && *request.ExpectedSeq != sequence {
		db.mu.RUnlock()
		return Result{}, fmt.Errorf("snapshot conflict: expected sequence %d, current is %d", *request.ExpectedSeq, sequence)
	}
	if sequence > 0 && request.RecordedAt <= lastRecordedAt {
		db.mu.RUnlock()
		return Result{}, fmt.Errorf("recorded_at %d must be greater than last commit time %d", request.RecordedAt, lastRecordedAt)
	}
	candidates, err := candidateRows(db.index, db.state.Rows, request.Corrections)
	if err != nil {
		db.mu.RUnlock()
		return Result{}, err
	}
	// Hold read references only until the lock is released; planning may run
	// concurrently with other readers, but nothing is published from this
	// generation unless it is still current at the exclusive re-check.
	baseRows := db.state.Rows
	ledger := db.state.Ledger.Clone()
	requests := cloneRequests(db.state.Requests)
	db.mu.RUnlock()
	if db.testHook != nil {
		db.testHook()
	}

	plan, err := db.planGroup(sequence, request, digest, candidates, baseRows, ledger.Root())
	if err != nil {
		// A planning failure may be an artifact of a stale candidate set; retry
		// the whole group before treating it as a real rejection.
		if db.generationAdvanced(sequence, generation) {
			return Result{}, errStaleGeneration
		}
		return Result{}, err
	}
	// Cheap early generation check before the quadratic state validation: if a
	// concurrent commit already landed, discard the whole plan set now.
	if db.generationAdvanced(sequence, generation) {
		return Result{}, errStaleGeneration
	}
	if err := ledger.Append(plan.receipt); err != nil {
		return Result{}, err
	}
	next := DurableState{
		Format: checkpointFormat, Sequence: sequence + 1, LastRecordedAt: request.RecordedAt,
		Rows: plan.rows, Ledger: *ledger, Requests: requests,
	}
	next.Requests[request.RequestID] = RequestRecord{Digest: digest, Result: plan.result.Clone()}
	if err := validateState(next); err != nil {
		if db.generationAdvanced(sequence, generation) {
			return Result{}, errStaleGeneration
		}
		return Result{}, err
	}

	db.mu.Lock()
	if db.state.Sequence != sequence || db.index.Version() != generation {
		db.mu.Unlock()
		return Result{}, errStaleGeneration
	}
	if prior, exists := db.state.Requests[request.RequestID]; exists {
		db.mu.Unlock()
		if prior.Digest != digest {
			return Result{}, fmt.Errorf("request_id %q was already used for different input", request.RequestID)
		}
		replayed := prior.Result.Clone()
		replayed.Replayed = true
		return replayed, nil
	}
	published, err := db.publish(request, next, plan.result)
	db.mu.Unlock()
	return published, err
}

// commitSerialized recomputes the whole group under the exclusive lock. It is
// the fallback when optimistic plans keep going stale; because the lock is held
// from candidate lookup through publication, the generation cannot move.
func (db *Database) commitSerialized(request GroupRequest, digest string) (Result, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if prior, exists := db.state.Requests[request.RequestID]; exists {
		if prior.Digest != digest {
			return Result{}, fmt.Errorf("request_id %q was already used for different input", request.RequestID)
		}
		result := prior.Result.Clone()
		result.Replayed = true
		return result, nil
	}
	sequence := db.state.Sequence
	if request.ExpectedSeq != nil && *request.ExpectedSeq != sequence {
		return Result{}, fmt.Errorf("snapshot conflict: expected sequence %d, current is %d", *request.ExpectedSeq, sequence)
	}
	if sequence > 0 && request.RecordedAt <= db.state.LastRecordedAt {
		return Result{}, fmt.Errorf("recorded_at %d must be greater than last commit time %d", request.RecordedAt, db.state.LastRecordedAt)
	}
	candidates, err := candidateRows(db.index, db.state.Rows, request.Corrections)
	if err != nil {
		return Result{}, err
	}
	plan, err := db.planGroup(sequence, request, digest, candidates, db.state.Rows, db.state.Ledger.Root())
	if err != nil {
		return Result{}, err
	}
	ledger := db.state.Ledger.Clone()
	if err := ledger.Append(plan.receipt); err != nil {
		return Result{}, err
	}
	next := DurableState{
		Format: checkpointFormat, Sequence: sequence + 1, LastRecordedAt: request.RecordedAt,
		Rows: plan.rows, Ledger: *ledger, Requests: cloneRequests(db.state.Requests),
	}
	next.Requests[request.RequestID] = RequestRecord{Digest: digest, Result: plan.result.Clone()}
	if err := validateState(next); err != nil {
		return Result{}, err
	}
	return db.publish(request, next, plan.result)
}

// publish journals a prepared state and only then installs it in memory. The
// caller must hold db.mu exclusively and must have re-verified the generation.
func (db *Database) publish(request GroupRequest, next DurableState, result Result) (Result, error) {
	prepareHash, err := db.journal.appendPrepare(result.Transaction, next.Sequence, next, result)
	if err != nil {
		return Result{}, err
	}
	if request.Fault == FaultAfterPrepare {
		return Result{}, fmt.Errorf("injected interruption at %s", request.Fault)
	}
	if err := db.journal.appendCommit(result.Transaction, next.Sequence, prepareHash); err != nil {
		return Result{}, err
	}
	if request.Fault == FaultAfterCommitMarker {
		return Result{}, fmt.Errorf("injected interruption at %s", request.Fault)
	}
	idx, err := index.Build(next.Rows, next.Sequence)
	if err != nil {
		return Result{}, err
	}
	db.state = next
	db.index = idx
	return result.Clone(), nil
}

func candidateRows(idx *index.Index, rows []temporal.Row, corrections []write.Correction) ([][]temporal.Row, error) {
	out := make([][]temporal.Row, len(corrections))
	for position, correction := range corrections {
		candidates, err := idx.CurrentRows(rows, correction.Key)
		if err != nil {
			return nil, err
		}
		out[position] = candidates
	}
	return out, nil
}

func (db *Database) generationAdvanced(sequence, generation uint64) bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.state.Sequence != sequence || db.index.Version() != generation
}

// groupPlan is the pure output of candidate-based planning. It carries the new
// working row set plus the receipt and result needed to publish the commit.
type groupPlan struct {
	rows    []temporal.Row
	receipt audit.Receipt
	result  Result
}

// planGroup derives every plan in the group from the supplied candidate sets.
// Callers pass exactly the current rows for each correction key, so this is
// equivalent to the exhaustive planner while touching only indexed candidates.
// The in-memory working set still contains the full state because the durable
// journal stores complete generations.
func (db *Database) planGroup(sequence uint64, request GroupRequest, digest string, candidates [][]temporal.Row, baseRows []temporal.Row, ledgerRoot string) (groupPlan, error) {
	nextSequence := sequence + 1
	transaction := transactionID(nextSequence, request.RequestID, digest)
	working := temporal.CloneRows(baseRows)
	plans := make([]write.Plan, 0, len(request.Corrections))
	for position, correction := range request.Corrections {
		plan, err := write.PlanCorrectionFromCandidates(candidates[position], correction, request.RecordedAt, nextSequence, transaction, request.RequestID)
		if err != nil {
			return groupPlan{}, fmt.Errorf("plan correction for %q: %w", correction.Key, err)
		}
		working, err = write.Apply(working, plan)
		if err != nil {
			return groupPlan{}, err
		}
		plans = append(plans, plan)
	}
	changes := changesFromPlans(plans)
	receipt, err := audit.BuildReceipt(ledgerRoot, nextSequence, transaction, request.RequestID, digest, request.RecordedAt, changes, len(working), false)
	if err != nil {
		return groupPlan{}, err
	}
	result := Result{
		Sequence: nextSequence, Transaction: transaction, RequestID: request.RequestID,
		RequestDigest: digest, RecordedAt: request.RecordedAt, AuditRoot: receipt.Root,
		Changes: changes, RowCount: len(working),
	}
	return groupPlan{rows: working, receipt: receipt, result: result}, nil
}

func (db *Database) Snapshot() query.Snapshot {
	db.mu.RLock()
	defer db.mu.RUnlock()
	rows := temporal.CloneRows(db.state.Rows)
	idx, err := index.Build(rows, db.state.Sequence)
	if err != nil {
		panic(err)
	}
	return query.Snapshot{Rows: rows, Index: idx, Ledger: db.state.Ledger.Clone(), Sequence: db.state.Sequence}
}

func (db *Database) DurableState() DurableState {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.state.Clone()
}

func (db *Database) Checkpoint() (string, error) {
	db.mu.RLock()
	state := db.state.Clone()
	db.mu.RUnlock()
	return writeCheckpoint(db.dir, state)
}

// InstallLegacy installs rows decoded by the real v1 codec into an empty
// database. The original recorded-from instants remain on the rows; the
// migration itself becomes sequence one and establishes the first audit root.
func (db *Database) InstallLegacy(requestID string, rows []temporal.Row) (Result, error) {
	if requestID == "" || len(rows) == 0 {
		return Result{}, fmt.Errorf("legacy import needs request identity and rows")
	}
	digest, err := audit.RequestDigest(struct {
		RequestID string         `json:"request_id"`
		Rows      []temporal.Row `json:"rows"`
	}{RequestID: requestID, Rows: rows})
	if err != nil {
		return Result{}, err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if prior, ok := db.state.Requests[requestID]; ok {
		if prior.Digest != digest {
			return Result{}, fmt.Errorf("request_id %q was already used for different input", requestID)
		}
		result := prior.Result.Clone()
		result.Replayed = true
		return result, nil
	}
	if db.state.Sequence != 0 || len(db.state.Rows) != 0 {
		return Result{}, fmt.Errorf("legacy import requires an empty database")
	}
	rows = temporal.CloneRows(rows)
	maxRecorded := rows[0].Recorded.From
	changesByKey := make(map[string]*audit.Change)
	for idx := range rows {
		rows[idx].Sequence = 1
		rows[idx].RequestID = requestID
		if rows[idx].Transaction == "" {
			rows[idx].Transaction = transactionID(1, requestID, digest)
		}
		if rows[idx].Recorded.From > maxRecorded {
			maxRecorded = rows[idx].Recorded.From
		}
		change := changesByKey[rows[idx].Key]
		if change == nil {
			change = &audit.Change{Key: rows[idx].Key, ValidFrom: rows[idx].Valid.From, ValidTo: rows[idx].Valid.To, Reason: "legacy-v1-import"}
			changesByKey[rows[idx].Key] = change
		}
		change.Created = append(change.Created, rows[idx].ID)
		if rows[idx].Valid.From < change.ValidFrom {
			change.ValidFrom = rows[idx].Valid.From
		}
		if rows[idx].Valid.To.Compare(change.ValidTo) > 0 {
			change.ValidTo = rows[idx].Valid.To
		}
	}
	if err := write.ValidateRows(rows); err != nil {
		return Result{}, err
	}
	keys := make([]string, 0, len(changesByKey))
	for key := range changesByKey {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	changes := make([]audit.Change, 0, len(keys))
	for _, key := range keys {
		sort.Strings(changesByKey[key].Created)
		changes = append(changes, *changesByKey[key])
	}
	transaction := transactionID(1, requestID, digest)
	receipt, err := audit.BuildReceipt(audit.GenesisRoot, 1, transaction, requestID, digest, maxRecorded, changes, len(rows), false)
	if err != nil {
		return Result{}, err
	}
	ledger := audit.NewLedger()
	if err := ledger.Append(receipt); err != nil {
		return Result{}, err
	}
	result := Result{Sequence: 1, Transaction: transaction, RequestID: requestID, RequestDigest: digest, RecordedAt: maxRecorded, AuditRoot: receipt.Root, Changes: changes, RowCount: len(rows)}
	next := DurableState{Format: checkpointFormat, Sequence: 1, LastRecordedAt: maxRecorded, Rows: rows, Ledger: *ledger, Requests: map[string]RequestRecord{requestID: {Digest: digest, Result: result.Clone()}}}
	if err := validateState(next); err != nil {
		return Result{}, err
	}
	prepareHash, err := db.journal.appendPrepare(transaction, 1, next, result)
	if err != nil {
		return Result{}, err
	}
	if err := db.journal.appendCommit(transaction, 1, prepareHash); err != nil {
		return Result{}, err
	}
	idx, err := index.Build(rows, 1)
	if err != nil {
		return Result{}, err
	}
	db.state, db.index = next, idx
	return result.Clone(), nil
}

func (db *Database) Reload() error {
	reopened, err := Open(db.dir)
	if err != nil {
		return err
	}
	db.mu.Lock()
	db.state = reopened.state
	db.index = reopened.index
	db.journal = reopened.journal
	db.mu.Unlock()
	return nil
}

func validateState(state DurableState) error {
	if state.Format != checkpointFormat {
		return fmt.Errorf("state has format %q", state.Format)
	}
	if err := write.ValidateRows(state.Rows); err != nil {
		return err
	}
	if err := state.Ledger.Validate(); err != nil {
		return err
	}
	if err := audit.ValidateLineage(state.Rows); err != nil {
		return err
	}
	if state.Ledger.LastSequence() != state.Sequence {
		return fmt.Errorf("ledger sequence %d differs from state %d", state.Ledger.LastSequence(), state.Sequence)
	}
	for requestID, record := range state.Requests {
		if requestID == "" || record.Digest == "" || record.Result.RequestID != requestID {
			return fmt.Errorf("invalid request registry entry %q", requestID)
		}
	}
	return nil
}

func changesFromPlans(plans []write.Plan) []audit.Change {
	changes := make([]audit.Change, 0, len(plans))
	for _, plan := range plans {
		change := audit.Change{
			Key: plan.Key, ValidFrom: plan.Correction.Valid.From, ValidTo: plan.Correction.Valid.To,
			Reason: plan.Correction.Reason,
		}
		for _, row := range plan.Closed {
			change.Closed = append(change.Closed, row.ID)
		}
		for _, row := range plan.Created {
			change.Created = append(change.Created, row.ID)
		}
		sort.Strings(change.Closed)
		sort.Strings(change.Created)
		changes = append(changes, change)
	}
	sort.Slice(changes, func(i, j int) bool { return changes[i].Key < changes[j].Key })
	return changes
}

func transactionID(sequence uint64, requestID, digest string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d\x00%s\x00%s", sequence, requestID, digest)))
	return hex.EncodeToString(sum[:12])
}

func cloneRequests(values map[string]RequestRecord) map[string]RequestRecord {
	out := make(map[string]RequestRecord, len(values)+1)
	for key, value := range values {
		value.Result = value.Result.Clone()
		out[key] = value
	}
	return out
}
