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

// projectionFact is the caller-visible content of one current row segment:
// its value, tombstone marker, and attributes. Fact equality is what the
// three-way merge uses to decide whether two branches made the same change.
type projectionFact struct {
	Value      temporal.Value    `json:"value"`
	Tombstone  bool              `json:"tombstone,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

func factFromRow(row temporal.Row) projectionFact {
	return projectionFact{Value: row.Value.Clone(), Tombstone: row.Tombstone, Attributes: cloneStringMap(row.Attributes)}
}

// emptyFact represents the absence of a current fact on a partition piece.
func emptyFact() projectionFact {
	return projectionFact{Value: temporal.MustValue("null")}
}

func (f projectionFact) equal(other projectionFact) bool {
	return f.Tombstone == other.Tombstone && f.Value.Equal(other.Value) && mapsEqualStrings(f.Attributes, other.Attributes)
}

func (f projectionFact) Clone() projectionFact {
	out := f
	out.Value = f.Value.Clone()
	out.Attributes = cloneStringMap(f.Attributes)
	return out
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

func mapsEqualStrings(left, right map[string]string) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if right[key] != value {
			return false
		}
	}
	return true
}

// MergeConflict is one atomic valid interval on which both descendants of the
// same base changed the same key. It carries the exact contenders so the
// caller can adjudicate segment by segment.
type MergeConflict struct {
	ID         string            `json:"id"`
	Key        string            `json:"key"`
	Valid      temporal.Interval `json:"valid"`
	LeftName   string            `json:"left_name"`
	RightName  string            `json:"right_name"`
	Reason     string            `json:"reason"`
	LeftValue  temporal.Value    `json:"left_value"`
	RightValue temporal.Value    `json:"right_value"`
	LeftTomb   bool              `json:"left_tombstone,omitempty"`
	RightTomb  bool              `json:"right_tombstone,omitempty"`
}

// MergeResolution adjudicates one conflict interval. Side must be left or
// right; the winner supplies the segment content and its branch provenance.
type MergeResolution struct {
	ConflictID string             `json:"conflict_id"`
	Side       temporal.MergeSide `json:"side"`
}

// MergeSegment is one atomic piece of the merged projection with its origin.
type MergeSegment struct {
	Key        string             `json:"key"`
	Valid      temporal.Interval  `json:"valid"`
	Fact       projectionFact     `json:"fact"`
	Side       temporal.MergeSide `json:"side"`
	Branch     string             `json:"branch"`
	ConflictID string             `json:"conflict_id,omitempty"`
}

// MergePlan is the pure, side-effect-free result of a three-way comparison.
// Auto-merged disjoint changes are already decided; every conflict must be
// adjudicated before the plan can be committed.
type MergePlan struct {
	BaseName  string          `json:"base_name"`
	LeftName  string          `json:"left_name"`
	RightName string          `json:"right_name"`
	Segments  []MergeSegment  `json:"segments"`
	Conflicts []MergeConflict `json:"conflicts"`
	// ChangedKeys lists every key whose merged projection differs from base.
	ChangedKeys []string `json:"changed_keys"`

	// baseRows keeps the base current rows for the assembly step; it is not
	// part of the JSON contract.
	baseRows []temporal.Row
}

// MergeRequest commits a planned three-way merge onto the receiving database.
type MergeRequest struct {
	RequestID   string            `json:"request_id"`
	RecordedAt  int64             `json:"recorded_at"`
	Base        BranchSnapshot    `json:"base"`
	Left        BranchSnapshot    `json:"left"`
	Right       BranchSnapshot    `json:"right"`
	Resolutions []MergeResolution `json:"resolutions,omitempty"`
	ExpectedSeq *uint64           `json:"expected_sequence,omitempty"`
	Fault       FaultPoint        `json:"fault,omitempty"`
}

func (r MergeRequest) digestInput() any {
	return struct {
		RequestID   string            `json:"request_id"`
		RecordedAt  int64             `json:"recorded_at"`
		Base        BranchSnapshot    `json:"base"`
		Left        BranchSnapshot    `json:"left"`
		Right       BranchSnapshot    `json:"right"`
		Resolutions []MergeResolution `json:"resolutions"`
	}{
		RequestID:   r.RequestID,
		RecordedAt:  r.RecordedAt,
		Base:        r.Base,
		Left:        r.Left,
		Right:       r.Right,
		Resolutions: r.Resolutions,
	}
}

// MergeResult is the single published outcome of a merge commit. A committed
// merge never carries unresolved conflicts; use PlanBranchMerge to inspect
// conflicts before committing.
type MergeResult struct {
	Result    Result         `json:"result"`
	Plan      MergePlan      `json:"plan"`
	Segments  []MergeSegment `json:"segments"`
	NoChanges bool           `json:"no_changes,omitempty"`
}

// PlanBranchMerge performs a three-way comparison against a common base.
// Disjoint left/right changes are accepted automatically; same-key overlap is
// returned as atomic conflict segments for explicit caller adjudication.
func PlanBranchMerge(base, left, right BranchSnapshot) (MergePlan, error) {
	if base.AuditRoot == "" || left.AuditRoot == "" || right.AuditRoot == "" {
		return MergePlan{}, fmt.Errorf("all three branches need audit identity")
	}
	baseByKey := currentRowsByKey(base.Rows)
	leftByKey := currentRowsByKey(left.Rows)
	rightByKey := currentRowsByKey(right.Rows)
	keySet := make(map[string]struct{})
	for key := range baseByKey {
		keySet[key] = struct{}{}
	}
	for key := range leftByKey {
		keySet[key] = struct{}{}
	}
	for key := range rightByKey {
		keySet[key] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	plan := MergePlan{BaseName: base.Name, LeftName: left.Name, RightName: right.Name, baseRows: temporal.CloneRows(base.Rows)}
	changed := make(map[string]struct{})
	for _, key := range keys {
		baseRows := baseByKey[key]
		leftRows := leftByKey[key]
		rightRows := rightByKey[key]
		if sameProjection(baseRows, leftRows) && sameProjection(baseRows, rightRows) {
			continue
		}
		segments, conflicts, err := planKeyMerge(key, baseRows, leftRows, rightRows, left.Name, right.Name)
		if err != nil {
			return MergePlan{}, err
		}
		if len(segments) > 0 || len(conflicts) > 0 {
			changed[key] = struct{}{}
		}
		plan.Segments = append(plan.Segments, segments...)
		plan.Conflicts = append(plan.Conflicts, conflicts...)
	}
	for key := range changed {
		plan.ChangedKeys = append(plan.ChangedKeys, key)
	}
	sort.Strings(plan.ChangedKeys)
	sortSegments(plan.Segments)
	sortConflicts(plan.Conflicts)
	return plan, nil
}

func sortSegments(segments []MergeSegment) {
	sort.Slice(segments, func(i, j int) bool {
		if segments[i].Key != segments[j].Key {
			return segments[i].Key < segments[j].Key
		}
		return segments[i].Valid.From < segments[j].Valid.From
	})
}

func sortConflicts(conflicts []MergeConflict) {
	sort.Slice(conflicts, func(i, j int) bool {
		if conflicts[i].Key != conflicts[j].Key {
			return conflicts[i].Key < conflicts[j].Key
		}
		return conflicts[i].Valid.From < conflicts[j].Valid.From
	})
}

// planKeyMerge partitions the union of one key's valid intervals into atomic
// pieces and classifies each piece as an automatic segment or a conflict.
func planKeyMerge(key string, baseRows, leftRows, rightRows []temporal.Row, leftName, rightName string) ([]MergeSegment, []MergeConflict, error) {
	var intervals []temporal.Interval
	for _, rows := range [][]temporal.Row{baseRows, leftRows, rightRows} {
		for _, row := range rows {
			intervals = append(intervals, row.Valid)
		}
	}
	parts, err := temporal.Partition(intervals)
	if err != nil {
		return nil, nil, fmt.Errorf("key %q: %w", key, err)
	}
	var segments []MergeSegment
	var conflicts []MergeConflict
	for _, part := range parts {
		baseRow, baseFound := rowCovering(baseRows, part)
		leftRow, leftFound := rowCovering(leftRows, part)
		rightRow, rightFound := rowCovering(rightRows, part)
		baseFact := factAt(baseRow, baseFound)
		// A branch that has no row for this piece did not change it there: its
		// effective fact is whatever the base says, never a synthetic empty.
		leftFact := baseFact
		if leftFound {
			leftFact = factFromRow(leftRow)
		}
		rightFact := baseFact
		if rightFound {
			rightFact = factFromRow(rightRow)
		}
		leftChanged := !baseFact.equal(leftFact)
		rightChanged := !baseFact.equal(rightFact)

		switch {
		case !leftChanged && !rightChanged:
			// Neither branch touched this piece: the existing base rows stay
			// in place, so the merge plan carries no segment for it.
			continue
		case leftChanged && !rightChanged:
			segments = append(segments, MergeSegment{Key: key, Valid: part, Fact: leftFact.Clone(), Side: temporal.MergeSideLeft, Branch: leftName})
		case rightChanged && !leftChanged:
			segments = append(segments, MergeSegment{Key: key, Valid: part, Fact: rightFact.Clone(), Side: temporal.MergeSideRight, Branch: rightName})
		default:
			// Both branches changed this piece. Identical edits converge;
			// everything else is a conflict the caller must adjudicate.
			if leftFact.equal(rightFact) {
				segments = append(segments, MergeSegment{Key: key, Valid: part, Fact: leftFact.Clone(), Side: temporal.MergeSideBoth, Branch: leftName})
				continue
			}
			conflict := MergeConflict{
				Key: key, Valid: part, LeftName: leftName, RightName: rightName,
				Reason: "both branches changed overlapping current projections",
			}
			if leftFound {
				conflict.LeftValue = leftRow.Value
				conflict.LeftTomb = leftRow.Tombstone
			} else {
				conflict.LeftValue = temporal.MustValue("null")
			}
			if rightFound {
				conflict.RightValue = rightRow.Value
				conflict.RightTomb = rightRow.Tombstone
			} else {
				conflict.RightValue = temporal.MustValue("null")
			}
			conflict.ID = conflictIdentity(conflict)
			conflicts = append(conflicts, conflict)
		}
	}
	return segments, conflicts, nil
}

func factAt(row temporal.Row, found bool) projectionFact {
	if !found {
		return emptyFact()
	}
	return factFromRow(row)
}

// rowCovering returns the current row whose valid interval covers the given
// atomic part. Current rows of one key never overlap, so at most one matches.
func rowCovering(rows []temporal.Row, part temporal.Interval) (temporal.Row, bool) {
	for _, row := range rows {
		if row.Valid.Covers(part) {
			return row, true
		}
	}
	return temporal.Row{}, false
}

// conflictIdentity is deterministic and independent of display names.
func conflictIdentity(conflict MergeConflict) string {
	payload := struct {
		Key       string            `json:"key"`
		Valid     temporal.Interval `json:"valid"`
		Left      temporal.Value    `json:"left"`
		Right     temporal.Value    `json:"right"`
		LeftTomb  bool              `json:"left_tombstone"`
		RightTomb bool              `json:"right_tombstone"`
	}{
		Key: conflict.Key, Valid: conflict.Valid,
		Left: conflict.LeftValue, Right: conflict.RightValue,
		LeftTomb: conflict.LeftTomb, RightTomb: conflict.RightTomb,
	}
	encoded, err := audit.RequestDigest(payload)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256([]byte(encoded))
	return hex.EncodeToString(sum[:12])
}

// MergeBranches commits a three-way merge. Disjoint changes land automatically;
// any unresolved same-key overlap makes the whole request fail before the
// journal is touched, so an unadjudicated merge has zero effect. The published
// commit carries one record time and one audit receipt; replaying the same
// request id with the same input returns the original receipt.
func (db *Database) MergeBranches(request MergeRequest) (MergeResult, error) {
	if err := request.validate(); err != nil {
		return MergeResult{}, err
	}
	digest, err := audit.RequestDigest(request.digestInput())
	if err != nil {
		return MergeResult{}, err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if prior, exists := db.state.Requests[request.RequestID]; exists {
		if prior.Digest != digest {
			return MergeResult{}, fmt.Errorf("request_id %q was already used for different input", request.RequestID)
		}
		if !prior.Result.Merge {
			return MergeResult{}, fmt.Errorf("request_id %q was not a merge request", request.RequestID)
		}
		// Re-derive the same deterministic plan from identical inputs and bind
		// it to the stored receipt; no second commit is created.
		replayed, err := db.reconstructMerge(request, prior.Result)
		if err != nil {
			return MergeResult{}, err
		}
		replayed.Result.Replayed = true
		return replayed, nil
	}
	if request.ExpectedSeq != nil && *request.ExpectedSeq != db.state.Sequence {
		return MergeResult{}, fmt.Errorf("snapshot conflict: expected sequence %d, current is %d", *request.ExpectedSeq, db.state.Sequence)
	}
	if db.state.Sequence > 0 && request.RecordedAt <= db.state.LastRecordedAt {
		return MergeResult{}, fmt.Errorf("recorded_at %d must be greater than last commit time %d", request.RecordedAt, db.state.LastRecordedAt)
	}

	plan, err := PlanBranchMerge(request.Base, request.Left, request.Right)
	if err != nil {
		return MergeResult{}, err
	}
	plan, err = applyResolutions(plan, request.Resolutions)
	if err != nil {
		return MergeResult{}, err
	}
	if len(plan.Conflicts) > 0 {
		return MergeResult{}, fmt.Errorf("merge has %d unresolved conflict segment(s); adjudicate every conflict before committing", len(plan.Conflicts))
	}

	sequence := db.state.Sequence + 1
	transaction := transactionID(sequence, request.RequestID, digest)
	working, changes, segments, err := db.assembleMerge(plan, request.RecordedAt, sequence, transaction, request.RequestID)
	if err != nil {
		return MergeResult{}, err
	}
	noop := len(changes) == 0
	receipt, err := audit.BuildReceipt(db.state.Ledger.Root(), sequence, transaction, request.RequestID, digest, request.RecordedAt, changes, len(working), noop)
	if err != nil {
		return MergeResult{}, err
	}
	ledger := db.state.Ledger.Clone()
	if err := ledger.Append(receipt); err != nil {
		return MergeResult{}, err
	}
	result := Result{
		Sequence: sequence, Transaction: transaction, RequestID: request.RequestID,
		RequestDigest: digest, RecordedAt: request.RecordedAt, AuditRoot: receipt.Root,
		Changes: changes, RowCount: len(working), Merge: true,
	}
	// The registry and journal store the plain receipt; the full per-segment
	// merge outcome is attached only to the copy returned to this caller.
	next := DurableState{
		Format: checkpointFormat, Sequence: sequence, LastRecordedAt: request.RecordedAt,
		Rows: working, Ledger: *ledger, Requests: cloneRequests(db.state.Requests),
	}
	next.Requests[request.RequestID] = RequestRecord{Digest: digest, Result: result.Clone()}
	if err := validateState(next); err != nil {
		return MergeResult{}, err
	}
	mergeOut := MergeResult{Result: result, Plan: plan, Segments: segments, NoChanges: noop}
	prepareHash, err := db.journal.appendPrepare(transaction, sequence, next, result)
	if err != nil {
		return MergeResult{}, err
	}
	if request.Fault == FaultAfterPrepare {
		return MergeResult{}, fmt.Errorf("injected interruption at %s", request.Fault)
	}
	if err := db.journal.appendCommit(transaction, sequence, prepareHash); err != nil {
		return MergeResult{}, err
	}
	if request.Fault == FaultAfterCommitMarker {
		return MergeResult{}, fmt.Errorf("injected interruption at %s", request.Fault)
	}
	idx, err := index.Build(next.Rows, next.Sequence)
	if err != nil {
		return MergeResult{}, err
	}
	db.state = next
	db.index = idx
	return mergeOut.Clone(), nil
}

// reconstructMerge rebuilds the per-segment outcome of an already-committed
// merge request from identical inputs. It writes nothing; the stored receipt
// supplies the audit identity and the re-derived plan supplies the segments.
func (db *Database) reconstructMerge(request MergeRequest, stored Result) (MergeResult, error) {
	plan, err := PlanBranchMerge(request.Base, request.Left, request.Right)
	if err != nil {
		return MergeResult{}, err
	}
	plan, err = applyResolutions(plan, request.Resolutions)
	if err != nil {
		return MergeResult{}, err
	}
	if len(plan.Conflicts) != 0 {
		return MergeResult{}, fmt.Errorf("replay of %q reproduces unresolved conflicts", request.RequestID)
	}
	var segments []MergeSegment
	for _, segment := range plan.Segments {
		// Only segments materialized at merge time are reported; pieces that
		// reproduced the base projection produced no durable rows.
		if segment.Side == temporal.MergeSideBase {
			continue
		}
		segments = append(segments, segment)
	}
	sortSegments(segments)
	out := MergeResult{
		Result:    stored.Clone(),
		Plan:      plan,
		Segments:  segments,
		NoChanges: len(stored.Changes) == 0,
	}
	return out, nil
}

func (r MergeRequest) validate() error {
	if r.RequestID == "" {
		return fmt.Errorf("request_id is required")
	}
	if r.RecordedAt == 0 {
		return fmt.Errorf("recorded_at is required")
	}
	if r.Fault != FaultNone && r.Fault != FaultAfterPrepare && r.Fault != FaultAfterCommitMarker {
		return fmt.Errorf("unknown fault point %q", r.Fault)
	}
	if r.Base.AuditRoot == "" || r.Left.AuditRoot == "" || r.Right.AuditRoot == "" {
		return fmt.Errorf("base, left, and right branch snapshots are required")
	}
	seen := make(map[string]struct{}, len(r.Resolutions))
	for _, resolution := range r.Resolutions {
		if resolution.ConflictID == "" {
			return fmt.Errorf("resolution is missing conflict_id")
		}
		if resolution.Side != temporal.MergeSideLeft && resolution.Side != temporal.MergeSideRight {
			return fmt.Errorf("resolution for %q must choose left or right", resolution.ConflictID)
		}
		if _, dup := seen[resolution.ConflictID]; dup {
			return fmt.Errorf("conflict %q is adjudicated more than once", resolution.ConflictID)
		}
		seen[resolution.ConflictID] = struct{}{}
	}
	return nil
}

// applyResolutions folds caller adjudications into the plan. Every resolution
// must match a current conflict; unknown ids are rejected before any write.
func applyResolutions(plan MergePlan, resolutions []MergeResolution) (MergePlan, error) {
	if len(resolutions) == 0 {
		return plan, nil
	}
	byID := make(map[string]MergeConflict, len(plan.Conflicts))
	for _, conflict := range plan.Conflicts {
		byID[conflict.ID] = conflict
	}
	segments := append([]MergeSegment(nil), plan.Segments...)
	for _, resolution := range resolutions {
		conflict, ok := byID[resolution.ConflictID]
		if !ok {
			return MergePlan{}, fmt.Errorf("resolution refers to unknown conflict %q", resolution.ConflictID)
		}
		delete(byID, resolution.ConflictID)
		var fact projectionFact
		var branch string
		switch resolution.Side {
		case temporal.MergeSideLeft:
			fact = factFromContender(conflict, true)
			branch = conflict.LeftName
		case temporal.MergeSideRight:
			fact = factFromContender(conflict, false)
			branch = conflict.RightName
		default:
			return MergePlan{}, fmt.Errorf("resolution for %q must choose left or right", resolution.ConflictID)
		}
		segments = append(segments, MergeSegment{
			Key: conflict.Key, Valid: conflict.Valid, Fact: fact, Side: resolution.Side,
			Branch: branch, ConflictID: conflict.ID,
		})
	}
	remaining := make([]MergeConflict, 0, len(byID))
	for _, conflict := range byID {
		remaining = append(remaining, conflict)
	}
	sortConflicts(remaining)
	sortSegments(segments)
	plan.Conflicts = remaining
	plan.Segments = segments
	return plan, nil
}

func factFromContender(conflict MergeConflict, left bool) projectionFact {
	if left {
		return projectionFact{Value: conflict.LeftValue, Tombstone: conflict.LeftTomb}
	}
	return projectionFact{Value: conflict.RightValue, Tombstone: conflict.RightTomb}
}

// assembleMerge turns a fully resolved plan into durable rows. The receiving
// database must still match the base projection for every touched key; any
// divergence means the base is stale and the merge is refused with no effect.
func (db *Database) assembleMerge(plan MergePlan, recordedAt int64, sequence uint64, transaction, requestID string) ([]temporal.Row, []audit.Change, []MergeSegment, error) {
	baseByKey := currentRowsByKey(plan.baseRows)
	mergedByKey := make(map[string][]MergeSegment)
	for _, segment := range plan.Segments {
		mergedByKey[segment.Key] = append(mergedByKey[segment.Key], segment)
	}
	for key := range mergedByKey {
		sort.Slice(mergedByKey[key], func(i, j int) bool { return mergedByKey[key][i].Valid.From < mergedByKey[key][j].Valid.From })
	}
	currentByKey := make(map[string][]temporal.Row)
	for _, row := range db.state.Rows {
		if row.Current() {
			currentByKey[row.Key] = append(currentByKey[row.Key], row.Clone())
		}
	}
	for key := range currentByKey {
		temporal.SortRows(currentByKey[key])
	}

	working := temporal.CloneRows(db.state.Rows)
	keys := append([]string(nil), plan.ChangedKeys...)
	sort.Strings(keys)
	var changes []audit.Change
	var published []MergeSegment
	ordinalByKey := make(map[string]int)
	for _, key := range keys {
		trunk := currentByKey[key]
		base := baseByKey[key]
		if !sameProjection(trunk, base) {
			return nil, nil, nil, fmt.Errorf("key %q moved on the receiving database since the merge base; rebase required", key)
		}
		segments := mergedByKey[key]
		// A touched key whose merged projection equals base produces no rows.
		if segmentsEqualProjection(segments, base) {
			continue
		}
		closed, created, change, err := assembleKey(key, trunk, segments, plan, recordedAt, sequence, transaction, requestID, ordinalByKey)
		if err != nil {
			return nil, nil, nil, err
		}
		working, err = write.Apply(working, write.Plan{
			Key: key, RecordedAt: recordedAt, Snapshot: sequence - 1,
			Closed: closed, Created: created,
		})
		if err != nil {
			return nil, nil, nil, fmt.Errorf("apply merge for key %q: %w", key, err)
		}
		changes = append(changes, change)
		published = append(published, segments...)
	}
	sort.Slice(changes, func(i, j int) bool { return changes[i].Key < changes[j].Key })
	sortSegments(published)
	return working, changes, published, nil
}

func assembleKey(key string, trunk []temporal.Row, segments []MergeSegment, plan MergePlan, recordedAt int64, sequence uint64, transaction, requestID string, ordinalByKey map[string]int) ([]temporal.Row, []temporal.Row, audit.Change, error) {
	change := audit.Change{Key: key, Reason: mergeReason(plan)}
	changedCoverage := unionCoverage(segments)
	ordinal := ordinalByKey[key]
	var closed []temporal.Row
	var created []temporal.Row

	// Close every current row intersecting the merged region and carry forward
	// the pieces that remain outside it.
	for _, source := range trunk {
		intersects := false
		for _, coverage := range changedCoverage {
			if _, ok := source.Valid.Intersection(coverage); ok {
				intersects = true
				break
			}
		}
		if !intersects {
			continue
		}
		if recordedAt <= source.Recorded.From {
			return nil, nil, audit.Change{}, fmt.Errorf("record time %d does not follow source row %s at %d", recordedAt, source.ID, source.Recorded.From)
		}
		closedRow := source.Clone()
		closedRow.Recorded.To = temporal.Finite(recordedAt)
		closed = append(closed, closedRow)
		change.Closed = append(change.Closed, source.ID)

		remaining := []temporal.Interval{source.Valid}
		for _, coverage := range changedCoverage {
			remaining = subtractIntervalList(remaining, coverage)
		}
		for _, fragment := range remaining {
			row := temporal.Row{
				ID:           temporal.StableRowID(key, fragment, recordedAt, sequence, ordinal),
				Key:          key,
				Valid:        fragment,
				Recorded:     temporal.MustInterval(recordedAt, temporal.Infinity()),
				Value:        source.Value,
				Tombstone:    source.Tombstone,
				Sequence:     sequence,
				Transaction:  transaction,
				RequestID:    requestID,
				Reason:       "carry-forward: " + source.Reason,
				Parents:      []string{source.ID},
				Attributes:   cloneStringMap(source.Attributes),
				BranchSource: &temporal.BranchSource{Side: temporal.MergeSideBase, Name: plan.BaseName},
			}
			ordinal++
			created = append(created, row)
			change.Created = append(change.Created, row.ID)
		}
	}

	// Materialize every merged segment with its branch provenance. Adjacent
	// segments are deliberately not coalesced so per-segment origin survives.
	for _, segment := range segments {
		sourceRow, _ := rowCovering(trunk, segment.Valid)
		var parents []string
		if sourceRow.ID != "" {
			parents = []string{sourceRow.ID}
		}
		row := temporal.Row{
			ID:           temporal.StableRowID(key, segment.Valid, recordedAt, sequence, ordinal),
			Key:          key,
			Valid:        segment.Valid,
			Recorded:     temporal.MustInterval(recordedAt, temporal.Infinity()),
			Value:        segment.Fact.Value,
			Tombstone:    segment.Fact.Tombstone,
			Sequence:     sequence,
			Transaction:  transaction,
			RequestID:    requestID,
			Reason:       segmentReason(segment, plan),
			Parents:      parents,
			Attributes:   cloneStringMap(segment.Fact.Attributes),
			BranchSource: &temporal.BranchSource{Side: segment.Side, Name: segment.Branch},
		}
		ordinal++
		created = append(created, row)
		change.Created = append(change.Created, row.ID)
	}
	ordinalByKey[key] = ordinal

	from, to := coverageBounds(changedCoverage)
	change.ValidFrom = from
	change.ValidTo = to
	sort.Strings(change.Closed)
	sort.Strings(change.Created)
	return closed, created, change, nil
}

func mergeReason(plan MergePlan) string {
	return fmt.Sprintf("three-way merge of %s and %s onto %s", plan.LeftName, plan.RightName, plan.BaseName)
}

func segmentReason(segment MergeSegment, plan MergePlan) string {
	switch segment.Side {
	case temporal.MergeSideLeft:
		return fmt.Sprintf("merge: segment from branch %s", plan.LeftName)
	case temporal.MergeSideRight:
		return fmt.Sprintf("merge: segment from branch %s", plan.RightName)
	case temporal.MergeSideBoth:
		return fmt.Sprintf("merge: identical change from branches %s and %s", plan.LeftName, plan.RightName)
	default:
		return "merge: base segment"
	}
}

func unionCoverage(segments []MergeSegment) []temporal.Interval {
	intervals := make([]temporal.Interval, 0, len(segments))
	for _, segment := range segments {
		intervals = append(intervals, segment.Valid)
	}
	normalized, err := temporal.Normalize(intervals)
	if err != nil {
		panic(err)
	}
	return normalized
}

func subtractIntervalList(intervals []temporal.Interval, cut temporal.Interval) []temporal.Interval {
	var out []temporal.Interval
	for _, interval := range intervals {
		out = append(out, interval.Subtract(cut)...)
	}
	return out
}

func coverageBounds(coverage []temporal.Interval) (int64, temporal.Bound) {
	from := coverage[0].From
	to := coverage[0].To
	for _, interval := range coverage[1:] {
		if interval.From < from {
			from = interval.From
		}
		if interval.To.Compare(to) > 0 {
			to = interval.To
		}
	}
	return from, to
}

// segmentsEqualProjection reports whether the merged segments reproduce the
// base projection, in which case the key needs no durable change at all.
func segmentsEqualProjection(segments []MergeSegment, baseRows []temporal.Row) bool {
	if len(segments) != len(baseRows) {
		return false
	}
	for idx, segment := range segments {
		row := baseRows[idx]
		if segment.Valid != row.Valid || !segment.Fact.equal(factFromRow(row)) {
			return false
		}
	}
	return true
}

func (r MergeResult) Clone() MergeResult {
	out := r
	out.Result = r.Result.Clone()
	out.Plan.Conflicts = append([]MergeConflict(nil), r.Plan.Conflicts...)
	out.Plan.Segments = cloneSegments(r.Plan.Segments)
	out.Plan.ChangedKeys = append([]string(nil), r.Plan.ChangedKeys...)
	out.Plan.baseRows = temporal.CloneRows(r.Plan.baseRows)
	out.Segments = cloneSegments(r.Segments)
	return out
}

func cloneSegments(segments []MergeSegment) []MergeSegment {
	out := make([]MergeSegment, len(segments))
	for idx, segment := range segments {
		segment.Fact = segment.Fact.Clone()
		out[idx] = segment
	}
	return out
}
