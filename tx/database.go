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
	frames, err := journal.recover(state.FrameNonce)
	if err != nil {
		return nil, err
	}
	for _, frame := range frames {
		if frame.State == nil || frame.Result == nil {
			return nil, fmt.Errorf("committed frame %d is incomplete", frame.Sequence)
		}
		if frame.FrameNonce != state.FrameNonce+1 {
			return nil, fmt.Errorf("journal recovery expected frame nonce %d, found %d", state.FrameNonce+1, frame.FrameNonce)
		}
		if frame.Operation == FrameCommit {
			if frame.Sequence != state.Sequence+1 {
				return nil, fmt.Errorf("journal recovery expected sequence %d, found %d", state.Sequence+1, frame.Sequence)
			}
		} else if frame.Sequence != state.Sequence {
			return nil, fmt.Errorf("registry frame sequence %d does not surround state %d", frame.Sequence, state.Sequence)
		}
		state = frame.State.Clone()
	}
	if state.Requests == nil {
		state.Requests = make(map[string]RequestRecord)
	}
	if state.Deferred == nil {
		state.Deferred = make(map[string]DeferredGroup)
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
	if request.ExpectedSeq != nil && *request.ExpectedSeq != db.state.Sequence {
		return Result{}, fmt.Errorf("snapshot conflict: expected sequence %d, current is %d", *request.ExpectedSeq, db.state.Sequence)
	}
	if db.state.Sequence > 0 && request.RecordedAt <= db.state.LastRecordedAt {
		return Result{}, fmt.Errorf("recorded_at %d must be greater than last commit time %d", request.RecordedAt, db.state.LastRecordedAt)
	}
	sequence := db.state.Sequence + 1
	transaction := transactionID(sequence, request.RequestID, digest)
	working := temporal.CloneRows(db.state.Rows)
	plans := make([]write.Plan, 0, len(request.Corrections))
	for _, correction := range request.Corrections {
		plan, err := write.PlanCorrection(working, correction, request.RecordedAt, sequence, transaction, request.RequestID)
		if err != nil {
			return Result{}, fmt.Errorf("plan correction for %q: %w", correction.Key, err)
		}
		working, err = write.Apply(working, plan)
		if err != nil {
			return Result{}, err
		}
		plans = append(plans, plan)
	}
	changes := changesFromPlans(plans)
	receipt, err := audit.BuildReceipt(db.state.Ledger.Root(), sequence, transaction, request.RequestID, digest, request.RecordedAt, changes, len(working), false)
	if err != nil {
		return Result{}, err
	}
	ledger := db.state.Ledger.Clone()
	if err := ledger.Append(receipt); err != nil {
		return Result{}, err
	}
	result := Result{
		Sequence: sequence, Transaction: transaction, RequestID: request.RequestID,
		RequestDigest: digest, RecordedAt: request.RecordedAt, AuditRoot: receipt.Root,
		Changes: changes, RowCount: len(working),
	}
	next := DurableState{
		Format: checkpointFormat, Sequence: sequence, FrameNonce: db.state.FrameNonce, LastRecordedAt: request.RecordedAt,
		Rows: working, Ledger: *ledger, Requests: cloneRequests(db.state.Requests),
		Deferred: cloneDeferred(db.state.Deferred),
	}
	next.Requests[request.RequestID] = RequestRecord{Digest: digest, Result: result.Clone()}
	next.FrameNonce = db.state.FrameNonce + 1
	if err := validateState(next); err != nil {
		return Result{}, err
	}
	prepareHash, err := db.journal.appendPrepare(FrameCommit, transaction, sequence, next, result)
	if err != nil {
		return Result{}, err
	}
	if request.Fault == FaultAfterPrepare {
		return Result{}, fmt.Errorf("injected interruption at %s", request.Fault)
	}
	if err := db.journal.appendCommit(FrameCommit, transaction, sequence, prepareHash); err != nil {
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
	next := DurableState{Format: checkpointFormat, Sequence: 1, FrameNonce: 1, LastRecordedAt: maxRecorded, Rows: rows, Ledger: *ledger, Requests: map[string]RequestRecord{requestID: {Digest: digest, Result: result.Clone()}}, Deferred: map[string]DeferredGroup{}}
	if err := validateState(next); err != nil {
		return Result{}, err
	}
	prepareHash, err := db.journal.appendPrepare(FrameCommit, transaction, 1, next, result)
	if err != nil {
		return Result{}, err
	}
	if err := db.journal.appendCommit(FrameCommit, transaction, 1, prepareHash); err != nil {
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
	if err := validateDeferredRegistry(state.Deferred); err != nil {
		return err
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
