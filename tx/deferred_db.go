package tx

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"

	"intervalbank/audit"
	"intervalbank/index"
	"intervalbank/temporal"
	"intervalbank/write"
)

// DeferredRequest registers a group of corrections that may become facts only
// at or after MaturesAt. AppliedAt records the original application time; it
// can precede MaturesAt. The recorded-at used at activation is chosen at
// processing time and is never taken from this request.
type DeferredRequest struct {
	RequestID   string             `json:"request_id"`
	AppliedAt   int64              `json:"applied_at"`
	MaturesAt   int64              `json:"matures_at"`
	Corrections []write.Correction `json:"corrections"`
}

func (r DeferredRequest) Validate() error {
	if r.RequestID == "" {
		return fmt.Errorf("request_id is required")
	}
	if r.MaturesAt <= r.AppliedAt {
		return fmt.Errorf("matures_at %d must be after applied_at %d", r.MaturesAt, r.AppliedAt)
	}
	if len(r.Corrections) == 0 {
		return fmt.Errorf("at least one correction is required")
	}
	seen := make(map[string]struct{}, len(r.Corrections))
	for idx, correction := range r.Corrections {
		if err := correction.Validate(); err != nil {
			return fmt.Errorf("correction %d: %w", idx, err)
		}
		if _, exists := seen[correction.Key]; exists {
			return fmt.Errorf("group contains more than one correction for key %q", correction.Key)
		}
		seen[correction.Key] = struct{}{}
	}
	return nil
}

// DeferredReceipt is the durable acknowledgement returned for every deferred
// lifecycle operation. Registry-only mutations keep Sequence at the current
// generation; activation reports the commit sequence that published the facts.
type DeferredReceipt struct {
	GroupID       string         `json:"group_id"`
	Status        DeferredStatus `json:"status"`
	Sequence      uint64         `json:"sequence"`
	Transaction   string         `json:"transaction,omitempty"`
	RequestID     string         `json:"request_id"`
	RequestDigest string         `json:"request_digest"`
	AppliedAt     int64          `json:"applied_at"`
	MaturesAt     int64          `json:"matures_at"`
	RecordedAt    int64          `json:"recorded_at,omitempty"`
	Replayed      bool           `json:"replayed,omitempty"`
	Result        *Result        `json:"result,omitempty"`
	BlockReason   string         `json:"block_reason,omitempty"`
}

// captureConditions snapshots the current value each correction observed over
// every part of its requested interval that was already populated. A correction
// that finds no current row contributes no condition; the caller rejects a
// registration whose group captures nothing.
func captureConditions(rows []temporal.Row, corrections []write.Correction) []DeferredCondition {
	conditions := make([]DeferredCondition, 0)
	for _, correction := range corrections {
		for _, row := range rows {
			if row.Key != correction.Key || !row.Current() {
				continue
			}
			intersection, overlaps := row.Valid.Intersection(correction.Valid)
			if !overlaps {
				continue
			}
			conditions = append(conditions, DeferredCondition{
				RowID: row.ID, Key: row.Key, Valid: row.Valid,
				Value: row.Value, Tombstone: row.Tombstone, ExpectValid: intersection,
			})
		}
	}
	sort.Slice(conditions, func(i, j int) bool {
		if conditions[i].Key != conditions[j].Key {
			return conditions[i].Key < conditions[j].Key
		}
		if conditions[i].ExpectValid.From != conditions[j].ExpectValid.From {
			return conditions[i].ExpectValid.From < conditions[j].ExpectValid.From
		}
		return conditions[i].RowID < conditions[j].RowID
	})
	return conditions
}

// coversEveryCorrection confirms each correction key has at least one captured
// old-row condition, so a group cannot partially target rows that do not exist.
func coversEveryCorrection(corrections []write.Correction, conditions []DeferredCondition) bool {
	covered := make(map[string]struct{}, len(conditions))
	for _, condition := range conditions {
		covered[condition.Key] = struct{}{}
	}
	for _, correction := range corrections {
		if _, ok := covered[correction.Key]; !ok {
			return false
		}
	}
	return len(conditions) > 0
}

// checkConditions verifies that the value observed at registration still holds
// over every expected sub-interval. Rows may have been split or renumbered by
// unrelated corrections, so row identity is not required: the current rows for
// the key must cover the whole expected interval and present the same value and
// tombstone flag at every instant.
func checkConditions(rows []temporal.Row, conditions []DeferredCondition) error {
	if len(conditions) == 0 {
		return fmt.Errorf("no old-row conditions were captured at registration")
	}
	for _, condition := range conditions {
		if err := intervalHoldsValue(rows, condition); err != nil {
			return err
		}
	}
	return nil
}

// intervalHoldsValue proves the whole expected interval is covered by current
// rows for the key carrying the observed value. It inspects every overlapping
// current row rather than sampling points, so a narrow nested change anywhere
// in the interval is detected.
func intervalHoldsValue(rows []temporal.Row, condition DeferredCondition) error {
	target := condition.ExpectValid
	var covering []temporal.Interval
	for _, row := range rows {
		if row.Key != condition.Key || !row.Current() {
			continue
		}
		intersection, overlaps := row.Valid.Intersection(target)
		if !overlaps {
			continue
		}
		if row.Tombstone != condition.Tombstone || !row.Value.Equal(condition.Value) {
			return fmt.Errorf("key %q changed value over the expected interval", condition.Key)
		}
		covering = append(covering, intersection)
	}
	normalized, err := temporal.Normalize(covering)
	if err != nil {
		return err
	}
	if len(normalized) == 0 {
		return fmt.Errorf("key %q no longer has a current fact over the expected interval", condition.Key)
	}
	if normalized[0].From > target.From {
		return fmt.Errorf("key %q no longer has a current fact covering the interval start", condition.Key)
	}
	if target.To.Infinite {
		if !normalized[len(normalized)-1].To.Infinite {
			return fmt.Errorf("key %q is no longer covered to infinity over the expected interval", condition.Key)
		}
		return nil
	}
	last := normalized[len(normalized)-1].To
	if last.Infinite || last.Value < target.To.Value {
		return fmt.Errorf("key %q no longer has a current fact covering the interval end", condition.Key)
	}
	// Normalize merges overlaps/adjacency, so a single run reaching both bounds
	// means the finite interval has no internal gap.
	if len(normalized) > 1 {
		for idx := 1; idx < len(normalized); idx++ {
			if normalized[idx].From > normalized[idx-1].To.Value {
				return fmt.Errorf("key %q has a coverage gap inside the expected interval", condition.Key)
			}
		}
	}
	return nil
}

func deferredTransactionID(kind string, requestID string, digest string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("deferred\x00%s\x00%s\x00%s", kind, requestID, digest)))
	return hex.EncodeToString(sum[:12])
}

// RegisterDeferred validates and stores a pending correction group without
// publishing any fact. Repeating the same request_id with identical input is
// idempotent; changed input is rejected.
func (db *Database) RegisterDeferred(request DeferredRequest) (DeferredReceipt, error) {
	if err := request.Validate(); err != nil {
		return DeferredReceipt{}, err
	}
	digest, err := audit.RequestDigest(request)
	if err != nil {
		return DeferredReceipt{}, err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if prior, exists := db.state.Requests[request.RequestID]; exists {
		if prior.Digest != digest {
			return DeferredReceipt{}, fmt.Errorf("request_id %q was already used for different input", request.RequestID)
		}
		group := findDeferredByRequest(db.state.Deferred, request.RequestID)
		if group == nil {
			return DeferredReceipt{}, fmt.Errorf("request_id %q is not a deferred registration", request.RequestID)
		}
		return DeferredReceipt{
			GroupID: group.ID, Status: group.Status, Sequence: db.state.Sequence,
			RequestID: request.RequestID, RequestDigest: digest, AppliedAt: group.AppliedAt,
			MaturesAt: group.MaturesAt, Replayed: true, BlockReason: group.BlockReason,
		}, nil
	}
	conditions := captureConditions(db.state.Rows, request.Corrections)
	if !coversEveryCorrection(request.Corrections, conditions) {
		return DeferredReceipt{}, fmt.Errorf("deferred correction must replace at least one existing current row for every key in the group")
	}
	transaction := deferredTransactionID("register", request.RequestID, digest)
	if _, collision := db.state.Deferred[transaction]; collision {
		return DeferredReceipt{}, fmt.Errorf("deferred group identity collision for %q", request.RequestID)
	}
	group := DeferredGroup{
		ID: transaction, RequestID: request.RequestID, Status: DeferredPending,
		Corrections: cloneCorrections(request.Corrections),
		AppliedAt:   request.AppliedAt, MaturesAt: request.MaturesAt, Conditions: conditions,
		RegistrationTxn: transaction,
	}
	next := db.state.Clone()
	if next.Deferred == nil {
		next.Deferred = make(map[string]DeferredGroup)
	}
	next.Deferred[group.ID] = group
	next.Requests = cloneRequests(db.state.Requests)
	next.Requests[request.RequestID] = RequestRecord{Digest: digest, Result: Result{
		Sequence: db.state.Sequence, Transaction: transaction, RequestID: request.RequestID,
		RequestDigest: digest, RecordedAt: request.AppliedAt, AuditRoot: db.state.Ledger.Root(),
		RowCount: len(db.state.Rows),
	}}
	if err := validateState(next); err != nil {
		return DeferredReceipt{}, err
	}
	receipt := DeferredReceipt{
		GroupID: group.ID, Status: group.Status, Sequence: next.Sequence, Transaction: transaction,
		RequestID: request.RequestID, RequestDigest: digest, AppliedAt: request.AppliedAt, MaturesAt: request.MaturesAt,
	}
	if err := db.appendRegistryFrame(FrameRegister, transaction, next, receipt); err != nil {
		return DeferredReceipt{}, err
	}
	return receipt, nil
}

// CancelDeferred revokes a pending or blocked group. Cancellation is terminal
// and mutually exclusive with activation; an already terminal group cannot be
// cancelled.
func (db *Database) CancelDeferred(requestID string, cancelledAt int64) (DeferredReceipt, error) {
	if requestID == "" {
		return DeferredReceipt{}, fmt.Errorf("request_id is required")
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	group, err := db.lookupGroupByRequest(requestID)
	if err != nil {
		return DeferredReceipt{}, err
	}
	if group.terminal() {
		return DeferredReceipt{}, fmt.Errorf("deferred group %q is already %s and cannot be cancelled", group.ID, group.Status)
	}
	digest, err := audit.RequestDigest(struct {
		Op    string `json:"op"`
		Group string `json:"group"`
		At    int64  `json:"at"`
	}{Op: "cancel_deferred", Group: group.ID, At: cancelledAt})
	if err != nil {
		return DeferredReceipt{}, err
	}
	transaction := deferredTransactionID("cancel", requestID, digest)
	next := db.state.Clone()
	updated := next.Deferred[group.ID]
	updated.Status = DeferredCancelled
	updated.CancelledAt = &cancelledAt
	updated.BlockReason = ""
	next.Deferred[group.ID] = updated
	if err := validateState(next); err != nil {
		return DeferredReceipt{}, err
	}
	receipt := DeferredReceipt{
		GroupID: group.ID, Status: DeferredCancelled, Sequence: next.Sequence, Transaction: transaction,
		RequestID: requestID, AppliedAt: updated.AppliedAt, MaturesAt: updated.MaturesAt, RecordedAt: cancelledAt,
	}
	if err := db.appendRegistryFrame(FrameCancel, transaction, next, receipt); err != nil {
		return DeferredReceipt{}, err
	}
	return receipt, nil
}

// ActivationResult reports what the scheduler did to one mature group.
type ActivationResult struct {
	GroupID     string         `json:"group_id"`
	Status      DeferredStatus `json:"status"`
	RecordedAt  int64          `json:"recorded_at,omitempty"`
	BlockReason string         `json:"block_reason,omitempty"`
	Result      *Result        `json:"result,omitempty"`
}

// ProcessReport summarizes one scheduler pass. Each due group reaches exactly
// one terminal or blocked outcome; a repeated pass never writes twice.
type ProcessReport struct {
	Now        int64              `json:"now"`
	Sequence   uint64             `json:"sequence"`
	Considered int                `json:"considered"`
	Activated  int                `json:"activated"`
	Blocked    int                `json:"blocked"`
	Results    []ActivationResult `json:"results"`
}

// ProcessDue runs every pending group whose maturity has been reached at now.
// Activation publication times are assigned strictly increasing starting at
// now so a single pass cannot collide with the monotonic commit clock. Groups
// whose old-row conditions fail are parked as blocked with no write.
func (db *Database) ProcessDue(now int64) (ProcessReport, error) {
	return db.processDue(now, FaultNone)
}

// ProcessDueWithFault runs the scheduler with an injected interruption at the
// activation commit boundary. It mirrors the deterministic recovery faults
// available to ordinary corrections and is used to prove crash safety.
func (db *Database) ProcessDueWithFault(now int64, fault FaultPoint) (ProcessReport, error) {
	return db.processDue(now, fault)
}

func (db *Database) processDue(now int64, fault FaultPoint) (ProcessReport, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	due := make([]DeferredGroup, 0)
	for _, group := range db.state.Deferred {
		if group.Status == DeferredPending && group.MaturesAt <= now {
			due = append(due, group)
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if due[i].MaturesAt != due[j].MaturesAt {
			return due[i].MaturesAt < due[j].MaturesAt
		}
		return due[i].ID < due[j].ID
	})
	report := ProcessReport{Now: now, Sequence: db.state.Sequence, Results: make([]ActivationResult, 0, len(due))}
	publicationTime := now
	for _, group := range due {
		report.Considered++
		if conditionErr := checkConditions(db.state.Rows, group.Conditions); conditionErr != nil {
			if _, err := db.parkBlockedLocked(group, conditionErr.Error(), publicationTime); err != nil {
				return ProcessReport{}, err
			}
			report.Blocked++
			report.Results = append(report.Results, ActivationResult{
				GroupID: group.ID, Status: DeferredBlocked, RecordedAt: publicationTime, BlockReason: conditionErr.Error(),
			})
			publicationTime++
			continue
		}
		recordedAt := publicationTime
		if db.state.Sequence > 0 && recordedAt <= db.state.LastRecordedAt {
			recordedAt = db.state.LastRecordedAt + 1
		}
		activationFault := fault
		result, err := db.activateLocked(group, recordedAt, activationFault)
		if err != nil {
			return ProcessReport{}, err
		}
		publicationTime = recordedAt + 1
		report.Activated++
		report.Results = append(report.Results, ActivationResult{
			GroupID: group.ID, Status: DeferredActive, RecordedAt: recordedAt, Result: &result,
		})
	}
	report.Sequence = db.state.Sequence
	return report, nil
}

// ActivateDeferred manually resolves a single mature pending or blocked group.
// A blocked group may be activated deliberately once the caller accepts the
// current state; pending groups still must have reached maturity.
func (db *Database) ActivateDeferred(requestID string, now int64) (DeferredReceipt, error) {
	if requestID == "" {
		return DeferredReceipt{}, fmt.Errorf("request_id is required")
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	group, err := db.lookupGroupByRequest(requestID)
	if err != nil {
		return DeferredReceipt{}, err
	}
	if group.Status == DeferredActive {
		return DeferredReceipt{
			GroupID: group.ID, Status: group.Status, Sequence: group.ActivatedSeq, Transaction: group.ActivatedTxn,
			RequestID: requestID, AppliedAt: group.AppliedAt, MaturesAt: group.MaturesAt, Replayed: true,
		}, nil
	}
	if group.Status == DeferredCancelled {
		return DeferredReceipt{}, fmt.Errorf("deferred group %q was cancelled and cannot be activated", group.ID)
	}
	if group.Status == DeferredPending && group.MaturesAt > now {
		return DeferredReceipt{}, fmt.Errorf("deferred group %q matures at %d, not yet due at %d", group.ID, group.MaturesAt, now)
	}
	recordedAt := now
	if db.state.Sequence > 0 && recordedAt <= db.state.LastRecordedAt {
		recordedAt = db.state.LastRecordedAt + 1
	}
	result, err := db.activateLocked(*group, recordedAt, FaultNone)
	if err != nil {
		return DeferredReceipt{}, err
	}
	return DeferredReceipt{
		GroupID: group.ID, Status: DeferredActive, Sequence: result.Sequence, Transaction: result.Transaction,
		RequestID: requestID, RequestDigest: result.RequestDigest, AppliedAt: group.AppliedAt,
		MaturesAt: group.MaturesAt, RecordedAt: recordedAt, Result: &result,
	}, nil
}

// activateLocked publishes a mature group through the normal commit pipeline.
// The group request id is namespaced so it cannot collide with ordinary
// corrections, and the group is marked active inside the same durable frame.
func (db *Database) activateLocked(group DeferredGroup, recordedAt int64, fault FaultPoint) (Result, error) {
	if db.state.Sequence > 0 && recordedAt <= db.state.LastRecordedAt {
		return Result{}, fmt.Errorf("publication time %d must follow last commit %d", recordedAt, db.state.LastRecordedAt)
	}
	activationRequestID := "deferred:" + group.ID
	request := GroupRequest{
		RequestID: activationRequestID, RecordedAt: recordedAt,
		Corrections: cloneCorrections(group.Corrections),
	}
	sequence := db.state.Sequence + 1
	digest, err := audit.RequestDigest(request)
	if err != nil {
		return Result{}, err
	}
	transaction := transactionID(sequence, activationRequestID, digest)
	working := temporal.CloneRows(db.state.Rows)
	plans := make([]write.Plan, 0, len(request.Corrections))
	for _, correction := range request.Corrections {
		plan, err := write.PlanCorrection(working, correction, recordedAt, sequence, transaction, activationRequestID)
		if err != nil {
			return Result{}, fmt.Errorf("plan deferred correction for %q: %w", correction.Key, err)
		}
		working, err = write.Apply(working, plan)
		if err != nil {
			return Result{}, err
		}
		plans = append(plans, plan)
	}
	changes := changesFromPlans(plans)
	receipt, err := audit.BuildReceipt(db.state.Ledger.Root(), sequence, transaction, activationRequestID, digest, recordedAt, changes, len(working), false)
	if err != nil {
		return Result{}, err
	}
	ledger := db.state.Ledger.Clone()
	if err := ledger.Append(receipt); err != nil {
		return Result{}, err
	}
	result := Result{
		Sequence: sequence, Transaction: transaction, RequestID: activationRequestID,
		RequestDigest: digest, RecordedAt: recordedAt, AuditRoot: receipt.Root,
		Changes: changes, RowCount: len(working),
	}
	next := DurableState{
		Format: checkpointFormat, Sequence: sequence, LastRecordedAt: recordedAt,
		Rows: working, Ledger: *ledger, Requests: cloneRequests(db.state.Requests),
		Deferred: cloneDeferred(db.state.Deferred),
	}
	next.Requests[activationRequestID] = RequestRecord{Digest: digest, Result: result.Clone()}
	activated := group.Clone()
	activated.Status = DeferredActive
	activated.ActivatedSeq = sequence
	activated.ActivatedTxn = transaction
	activated.BlockReason = ""
	next.Deferred[group.ID] = activated
	next.FrameNonce = db.state.FrameNonce + 1
	if err := validateState(next); err != nil {
		return Result{}, err
	}
	prepareHash, err := db.journal.appendPrepare(FrameCommit, transaction, sequence, next, result)
	if err != nil {
		return Result{}, err
	}
	if fault == FaultAfterPrepare {
		return Result{}, fmt.Errorf("injected interruption at %s", fault)
	}
	if err := db.journal.appendCommit(FrameCommit, transaction, sequence, prepareHash); err != nil {
		return Result{}, err
	}
	if fault == FaultAfterCommitMarker {
		return Result{}, fmt.Errorf("injected interruption at %s", fault)
	}
	idx, err := index.Build(next.Rows, next.Sequence)
	if err != nil {
		return Result{}, err
	}
	db.state = next
	db.index = idx
	return result.Clone(), nil
}

// parkBlockedLocked records a blocked outcome with no fact write through a
// registry frame. A blocked group stays visible to operators and can be
// cancelled or manually activated later.
func (db *Database) parkBlockedLocked(group DeferredGroup, reason string, at int64) (DeferredReceipt, error) {
	digest, err := audit.RequestDigest(struct {
		Op     string `json:"op"`
		Group  string `json:"group"`
		At     int64  `json:"at"`
		Reason string `json:"reason"`
	}{Op: "block_deferred", Group: group.ID, At: at, Reason: reason})
	if err != nil {
		return DeferredReceipt{}, err
	}
	transaction := deferredTransactionID("block", group.ID, digest)
	next := db.state.Clone()
	updated := next.Deferred[group.ID]
	updated.Status = DeferredBlocked
	updated.BlockReason = reason
	next.Deferred[group.ID] = updated
	if err := validateState(next); err != nil {
		return DeferredReceipt{}, err
	}
	receipt := DeferredReceipt{
		GroupID: group.ID, Status: DeferredBlocked, Sequence: next.Sequence, Transaction: transaction,
		AppliedAt: updated.AppliedAt, MaturesAt: updated.MaturesAt, RecordedAt: at, BlockReason: reason,
	}
	if err := db.appendRegistryFrame(FrameBlock, transaction, next, receipt); err != nil {
		return DeferredReceipt{}, err
	}
	return receipt, nil
}

// appendRegistryFrame durably stores a registry-only mutation. The ledger
// sequence is unchanged; prepare/commit still make the change crash-safe and
// idempotent on reopen.
func (db *Database) appendRegistryFrame(operation FrameOperation, transaction string, next DurableState, receipt DeferredReceipt) error {
	next.FrameNonce = db.state.FrameNonce + 1
	if err := validateState(next); err != nil {
		return err
	}
	result := Result{
		Sequence: next.Sequence, Transaction: transaction, RequestID: receipt.RequestID,
		RequestDigest: receipt.RequestDigest, RecordedAt: receipt.RecordedAt,
		AuditRoot: next.Ledger.Root(), RowCount: len(next.Rows),
	}
	prepareHash, err := db.journal.appendPrepare(operation, transaction, next.Sequence, next, result)
	if err != nil {
		return err
	}
	if err := db.journal.appendCommit(operation, transaction, next.Sequence, prepareHash); err != nil {
		return err
	}
	idx, err := index.Build(next.Rows, next.Sequence)
	if err != nil {
		return err
	}
	db.state = next
	db.index = idx
	return nil
}

func (db *Database) lookupGroupByRequest(requestID string) (*DeferredGroup, error) {
	group := findDeferredByRequest(db.state.Deferred, requestID)
	if group == nil {
		return nil, fmt.Errorf("no deferred group for request_id %q", requestID)
	}
	return group, nil
}

func findDeferredByRequest(groups map[string]DeferredGroup, requestID string) *DeferredGroup {
	for _, group := range groups {
		if group.RegistrationRequestID() == requestID {
			copy := group
			return &copy
		}
	}
	return nil
}

// DeferredStatusReport exposes one group without exposing mutable internals.
type DeferredStatusReport struct {
	GroupID         string              `json:"group_id"`
	Status          DeferredStatus      `json:"status"`
	AppliedAt       int64               `json:"applied_at"`
	MaturesAt       int64               `json:"matures_at"`
	ActivatedSeq    uint64              `json:"activated_sequence,omitempty"`
	ActivatedTxn    string              `json:"activated_transaction,omitempty"`
	BlockReason     string              `json:"block_reason,omitempty"`
	CancelledAt     *int64              `json:"cancelled_at,omitempty"`
	RegistrationTxn string              `json:"registration_transaction"`
	Conditions      []DeferredCondition `json:"conditions,omitempty"`
	CorrectionCount int                 `json:"correction_count"`
}

// DeferredRegistryReport lists groups in a stable order.
type DeferredRegistryReport struct {
	Sequence uint64                 `json:"sequence"`
	Groups   []DeferredStatusReport `json:"groups"`
}

func (db *Database) DeferredStatus(requestID string) (DeferredStatusReport, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	group, err := db.lookupGroupByRequest(requestID)
	if err != nil {
		return DeferredStatusReport{}, err
	}
	return statusReport(*group), nil
}

func (db *Database) DeferredRegistry() DeferredRegistryReport {
	db.mu.RLock()
	defer db.mu.RUnlock()
	groups := sortedDeferredGroups(db.state.Deferred)
	reports := make([]DeferredStatusReport, 0, len(groups))
	for _, group := range groups {
		reports = append(reports, statusReport(group))
	}
	return DeferredRegistryReport{Sequence: db.state.Sequence, Groups: reports}
}

func statusReport(group DeferredGroup) DeferredStatusReport {
	report := DeferredStatusReport{
		GroupID: group.ID, Status: group.Status, AppliedAt: group.AppliedAt, MaturesAt: group.MaturesAt,
		ActivatedSeq: group.ActivatedSeq, ActivatedTxn: group.ActivatedTxn, BlockReason: group.BlockReason,
		RegistrationTxn: group.RegistrationTxn,
		Conditions:      append([]DeferredCondition(nil), group.Conditions...), CorrectionCount: len(group.Corrections),
	}
	if group.CancelledAt != nil {
		cancelledAt := *group.CancelledAt
		report.CancelledAt = &cancelledAt
	}
	return report
}

func cloneCorrections(corrections []write.Correction) []write.Correction {
	out := make([]write.Correction, len(corrections))
	for idx, correction := range corrections {
		out[idx] = cloneCorrection(correction)
	}
	return out
}
