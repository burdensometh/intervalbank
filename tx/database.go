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
	frames, err := journal.recover(state.Sequence)
	if err != nil {
		return nil, err
	}
	for _, frame := range frames {
		if frame.State == nil || frame.Result == nil {
			return nil, fmt.Errorf("committed frame %d is incomplete", frame.Sequence)
		}
		// Ordinary frames add exactly one receipt. A legacy import frame adds
		// several contiguous receipts (one per original v1 record time), so the
		// frame sequence may jump; the ledger must still extend ours without a
		// gap and continue from the root we already hold.
		if frame.Sequence <= state.Sequence {
			return nil, fmt.Errorf("journal recovery frame sequence %d does not follow %d", frame.Sequence, state.Sequence)
		}
		if frame.State.Sequence != frame.Sequence || frame.State.Ledger.LastSequence() != frame.Sequence {
			return nil, fmt.Errorf("journal frame %d state is not bound to its sequence", frame.Sequence)
		}
		incoming := frame.State.Ledger.Receipts
		if uint64(len(incoming)) < frame.Sequence {
			return nil, fmt.Errorf("journal frame %d ledger is missing receipts", frame.Sequence)
		}
		block := incoming[state.Ledger.LastSequence():]
		expectedSequence := state.Ledger.LastSequence()
		previousRoot := state.Ledger.Root()
		for _, receipt := range block {
			expectedSequence++
			if receipt.Sequence != expectedSequence || receipt.PreviousRoot != previousRoot {
				return nil, fmt.Errorf("journal frame %d breaks the receipt chain at sequence %d", frame.Sequence, expectedSequence)
			}
			expected, err := audit.ReceiptRootOf(receipt)
			if err != nil {
				return nil, err
			}
			if expected != receipt.Root {
				return nil, fmt.Errorf("journal frame %d receipt %d has invalid root", frame.Sequence, receipt.Sequence)
			}
			previousRoot = receipt.Root
		}
		if expectedSequence != frame.Sequence {
			return nil, fmt.Errorf("journal frame %d does not complete the receipt chain", frame.Sequence)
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
		Format: checkpointFormat, Sequence: sequence, LastRecordedAt: request.RecordedAt,
		Rows: working, Ledger: *ledger, Requests: cloneRequests(db.state.Requests),
	}
	next.Requests[request.RequestID] = RequestRecord{Digest: digest, Result: result.Clone()}
	if err := validateState(next); err != nil {
		return Result{}, err
	}
	prepareHash, err := db.journal.appendPrepare(transaction, sequence, next, result)
	if err != nil {
		return Result{}, err
	}
	if request.Fault == FaultAfterPrepare {
		return Result{}, fmt.Errorf("injected interruption at %s", request.Fault)
	}
	if err := db.journal.appendCommit(transaction, sequence, prepareHash); err != nil {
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
// database.
//
// Every legacy row keeps the recorded-from instant it carried in v1. Rows are
// grouped by that instant and each group becomes its own audit receipt stamped
// with the same recorded time, so a reader at any historical record instant
// gets a non-genesis root that already proves the facts visible then. All
// receipts are appended in one prepare/commit frame: an interruption leaves
// nothing behind, and replaying the same request_id after reopen completes the
// import without creating any additional effect. Later corrections simply
// extend the resulting receipt chain.
func (db *Database) InstallLegacy(requestID string, rows []temporal.Row, fault FaultPoint) (Result, error) {
	if requestID == "" || len(rows) == 0 {
		return Result{}, fmt.Errorf("legacy import needs request identity and rows")
	}
	if fault != FaultNone && fault != FaultAfterPrepare && fault != FaultAfterCommitMarker {
		return Result{}, fmt.Errorf("unknown fault point %q", fault)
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

	// Group legacy facts by their original known record time and process the
	// groups in ascending time order so receipts describe a strict history.
	times := make([]int64, 0)
	rowsByTime := make(map[int64][]temporal.Row)
	for _, row := range rows {
		if _, seen := rowsByTime[row.Recorded.From]; !seen {
			times = append(times, row.Recorded.From)
		}
		rowsByTime[row.Recorded.From] = append(rowsByTime[row.Recorded.From], row)
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })

	ledger := audit.NewLedger()
	receipts := make([]audit.Receipt, 0, len(times))
	changesByTime := make(map[int64][]audit.Change)
	sequence := uint64(0)
	maxRecorded := rows[0].Recorded.From
	for _, recordedAt := range times {
		sequence++
		transaction := transactionID(sequence, requestID, digest)
		groupRows := rowsByTime[recordedAt]
		temporal.SortRows(groupRows)

		// Rows are re-sequenced onto the receipt that introduces them while
		// keeping their v1 recorded-from and their stable row identity.
		for idx := range groupRows {
			groupRows[idx].Sequence = sequence
			groupRows[idx].Transaction = transaction
			groupRows[idx].RequestID = requestID
		}

		changeMap := make(map[string]*audit.Change)
		for _, row := range groupRows {
			change := changeMap[row.Key]
			if change == nil {
				change = &audit.Change{Key: row.Key, ValidFrom: row.Valid.From, ValidTo: row.Valid.To, Reason: "legacy-v1-import"}
				changeMap[row.Key] = change
			}
			change.Created = append(change.Created, row.ID)
			if row.Valid.From < change.ValidFrom {
				change.ValidFrom = row.Valid.From
			}
			if row.Valid.To.Compare(change.ValidTo) > 0 {
				change.ValidTo = row.Valid.To
			}
		}
		keys := make([]string, 0, len(changeMap))
		for key := range changeMap {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		changes := make([]audit.Change, 0, len(keys))
		for _, key := range keys {
			sort.Strings(changeMap[key].Created)
			changes = append(changes, *changeMap[key])
		}
		changesByTime[recordedAt] = changes

		// The receipt root is also the running ledger root; it binds this
		// group's rows to every earlier import group.
		receipt, err := audit.BuildReceipt(ledger.Root(), sequence, transaction, requestID, digest, recordedAt, changes, len(rows), false)
		if err != nil {
			return Result{}, err
		}
		if err := ledger.Append(receipt); err != nil {
			return Result{}, err
		}
		receipts = append(receipts, receipt)
		if recordedAt > maxRecorded {
			maxRecorded = recordedAt
		}
	}

	// Rebuild the row slice in the canonical order from the ordered groups.
	orderedRows := make([]temporal.Row, 0, len(rows))
	for _, recordedAt := range times {
		orderedRows = append(orderedRows, rowsByTime[recordedAt]...)
	}
	temporal.SortRows(orderedRows)
	if err := write.ValidateRows(orderedRows); err != nil {
		return Result{}, err
	}

	lastReceipt := receipts[len(receipts)-1]
	result := Result{
		Sequence: sequence, Transaction: lastReceipt.Transaction, RequestID: requestID,
		RequestDigest: digest, RecordedAt: maxRecorded, AuditRoot: lastReceipt.Root,
		Changes: changesByTime[maxRecorded], RowCount: len(orderedRows), ImportedReceipts: receipts,
	}
	next := DurableState{
		Format: checkpointFormat, Sequence: sequence, LastRecordedAt: maxRecorded,
		Rows: orderedRows, Ledger: *ledger, Requests: map[string]RequestRecord{requestID: {Digest: digest, Result: result.Clone()}},
	}
	if err := validateState(next); err != nil {
		return Result{}, err
	}
	// One frame covers the whole import: recovery either applies every import
	// receipt together or none of them.
	prepareHash, err := db.journal.appendPrepare(lastReceipt.Transaction, sequence, next, result)
	if err != nil {
		return Result{}, err
	}
	if fault == FaultAfterPrepare {
		return Result{}, fmt.Errorf("injected interruption at %s", fault)
	}
	if err := db.journal.appendCommit(lastReceipt.Transaction, sequence, prepareHash); err != nil {
		return Result{}, err
	}
	if fault == FaultAfterCommitMarker {
		return Result{}, fmt.Errorf("injected interruption at %s", fault)
	}
	idx, err := index.Build(orderedRows, sequence)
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
