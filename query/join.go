package query

import (
	"fmt"
	"math"
	"sort"

	"intervalbank/audit"
	"intervalbank/temporal"
)

// JoinSemantics selects how a missing or tombstoned side participates in a
// joined segment. The caller always chooses explicitly; the implementation
// never infers a default.
type JoinSemantics string

const (
	// JoinInner emits only segments where both sides are present, non-deleted
	// facts at the requested valid and recorded instant.
	JoinInner JoinSemantics = "inner"
	// JoinLeft emits every segment where the left side is a present, non-deleted
	// fact. A right side that is missing or tombstoned is reported with
	// Present=false instead of dropping the left fact.
	JoinLeft JoinSemantics = "left"
)

func ParseJoinSemantics(text string) (JoinSemantics, error) {
	switch JoinSemantics(text) {
	case JoinInner:
		return JoinInner, nil
	case JoinLeft:
		return JoinLeft, nil
	default:
		return "", fmt.Errorf("join semantics %q must be %q or %q", text, JoinInner, JoinLeft)
	}
}

// JoinSide is the audited identity of one side of a joined segment. Present is
// true only for a live (non-tombstone) fact; Deleted records a tombstone so an
// left-join reader can distinguish "absent" from "known to be deleted".
type JoinSide struct {
	Key       string         `json:"key"`
	Present   bool           `json:"present"`
	Deleted   bool           `json:"deleted,omitempty"`
	Tombstone bool           `json:"tombstone,omitempty"`
	Value     temporal.Value `json:"value,omitempty"`
	RowID     string         `json:"row_id,omitempty"`
	Sequence  uint64         `json:"sequence,omitempty"`
	Root      string         `json:"root"`
}

// JoinSegment is a maximal valid-time interval over which both sides keep the
// same row identities and values at one recorded instant. Its Valid bounds are
// cut from every boundary of both sides, so a segment never straddles an
// atomic change on either side.
type JoinSegment struct {
	Valid   temporal.Interval `json:"valid"`
	Left    JoinSide          `json:"left"`
	Right   JoinSide          `json:"right"`
	Matched bool              `json:"matched"`
}

// JoinEvidence binds the whole result to exactly one commit generation and to
// the audit roots plus row identities that prove where each side's values came
// from.
type JoinEvidence struct {
	Semantics       JoinSemantics     `json:"semantics"`
	Valid           temporal.Interval `json:"valid"`
	LeftKey         string            `json:"left_key"`
	RightKey        string            `json:"right_key"`
	RecordedAt      int64             `json:"recorded_at"`
	Generation      uint64            `json:"generation"`
	GenerationRoot  string            `json:"generation_root"`
	LeftRoot        string            `json:"left_root"`
	RightRoot       string            `json:"right_root"`
	SnapshotDigest  string            `json:"snapshot_digest"`
	LeftRows        []string          `json:"left_rows,omitempty"`
	RightRows       []string          `json:"right_rows,omitempty"`
	Segments        int               `json:"segments"`
	MatchedSegments int               `json:"matched_segments"`
}

// JoinOutput is a complete join result: the emitted segments together with the
// generation and provenance evidence for both sides.
type JoinOutput struct {
	Semantics JoinSemantics `json:"semantics"`
	Segments  []JoinSegment `json:"segments"`
	Evidence  JoinEvidence  `json:"evidence"`
}

// JoinAt joins two keys at one shared valid instant and one shared recorded
// ("known") instant. Both sides are read from the same snapshot generation at
// the same recorded_at, so a point join can never mix two commit generations.
func JoinAt(snapshot Snapshot, leftKey, rightKey string, validAt, recordedAt int64, semantics JoinSemantics) (JoinOutput, error) {
	if err := checkJoinSnapshot(snapshot, leftKey, rightKey, semantics); err != nil {
		return JoinOutput{}, err
	}
	left, err := Point(snapshot, leftKey, validAt, recordedAt)
	if err != nil {
		return JoinOutput{}, err
	}
	right, err := Point(snapshot, rightKey, validAt, recordedAt)
	if err != nil {
		return JoinOutput{}, err
	}
	segment := JoinSegment{
		Valid: pointInterval(validAt),
		Left:  sideFromResult(leftKey, left),
		Right: sideFromResult(rightKey, right),
	}
	segment.Left.Root, segment.Right.Root = left.AuditRoot, right.AuditRoot
	segment.Matched = segment.Left.Present && segment.Right.Present
	segments := filterJoinSegments([]JoinSegment{segment}, semantics)
	return buildJoinOutput(snapshot, leftKey, rightKey, segment.Valid, recordedAt, semantics, segments)
}

// JoinRange joins two keys over one shared valid range and one shared recorded
// instant. The range is cut at every boundary from both sides, so each emitted
// segment is atomic on both sides and stable across repeated calls. Missing and
// tombstoned sides are resolved with the caller-selected inner or left
// semantics.
func JoinRange(snapshot Snapshot, leftKey, rightKey string, valid temporal.Interval, recordedAt int64, semantics JoinSemantics) (JoinOutput, error) {
	if err := checkJoinSnapshot(snapshot, leftKey, rightKey, semantics); err != nil {
		return JoinOutput{}, err
	}
	if err := valid.Validate(); err != nil {
		return JoinOutput{}, err
	}
	var intervals []temporal.Interval
	intervals = append(intervals, valid)
	intervals = append(intervals, sideBoundaries(snapshot, leftKey, valid, recordedAt)...)
	intervals = append(intervals, sideBoundaries(snapshot, rightKey, valid, recordedAt)...)
	partition, err := temporal.Partition(intervals)
	if err != nil {
		return JoinOutput{}, err
	}
	segments := make([]JoinSegment, 0, len(partition))
	for _, piece := range partition {
		clipped, ok := piece.Intersection(valid)
		if !ok {
			continue
		}
		left, err := Point(snapshot, leftKey, clipped.From, recordedAt)
		if err != nil {
			return JoinOutput{}, err
		}
		right, err := Point(snapshot, rightKey, clipped.From, recordedAt)
		if err != nil {
			return JoinOutput{}, err
		}
		segment := JoinSegment{
			Valid: clipped,
			Left:  sideFromResult(leftKey, left),
			Right: sideFromResult(rightKey, right),
		}
		segment.Left.Root, segment.Right.Root = left.AuditRoot, right.AuditRoot
		segment.Matched = segment.Left.Present && segment.Right.Present
		segments = append(segments, segment)
	}
	segments = filterJoinSegments(segments, semantics)
	return buildJoinOutput(snapshot, leftKey, rightKey, valid, recordedAt, semantics, segments)
}

func filterJoinSegments(segments []JoinSegment, semantics JoinSemantics) []JoinSegment {
	out := make([]JoinSegment, 0, len(segments))
	for _, segment := range segments {
		if !segment.Left.Present {
			continue
		}
		if semantics == JoinInner && !segment.Right.Present {
			continue
		}
		out = append(out, segment)
	}
	return out
}

func buildJoinOutput(snapshot Snapshot, leftKey, rightKey string, valid temporal.Interval, recordedAt int64, semantics JoinSemantics, segments []JoinSegment) (JoinOutput, error) {
	root := snapshot.Ledger.RootAtRecorded(recordedAt)
	digest, err := audit.SnapshotDigest(snapshot.Rows, snapshot.Ledger.Root(), snapshot.Sequence)
	if err != nil {
		return JoinOutput{}, err
	}
	evidence := JoinEvidence{
		Semantics: semantics, Valid: valid, LeftKey: leftKey, RightKey: rightKey,
		RecordedAt: recordedAt, Generation: snapshot.Sequence, GenerationRoot: snapshot.Ledger.Root(),
		LeftRoot: root, RightRoot: root, SnapshotDigest: digest, Segments: len(segments),
	}
	leftIDs := make(map[string]struct{})
	rightIDs := make(map[string]struct{})
	for _, segment := range segments {
		if segment.Matched {
			evidence.MatchedSegments++
		}
		if segment.Left.RowID != "" {
			leftIDs[segment.Left.RowID] = struct{}{}
		}
		if segment.Right.RowID != "" {
			rightIDs[segment.Right.RowID] = struct{}{}
		}
	}
	evidence.LeftRows = sortedIDs(leftIDs)
	evidence.RightRows = sortedIDs(rightIDs)
	return JoinOutput{Semantics: semantics, Segments: segments, Evidence: evidence}, nil
}

func checkJoinSnapshot(snapshot Snapshot, leftKey, rightKey string, semantics JoinSemantics) error {
	if leftKey == "" || rightKey == "" {
		return fmt.Errorf("join requires both left_key and right_key")
	}
	if semantics != JoinInner && semantics != JoinLeft {
		return fmt.Errorf("join semantics %q must be %q or %q", semantics, JoinInner, JoinLeft)
	}
	if snapshot.Index == nil || snapshot.Ledger == nil {
		return fmt.Errorf("join snapshot is incomplete")
	}
	// A join must read one immutable commit generation. If the receipt ledger
	// and the row generation disagree, the result could silently mix time views.
	if snapshot.Ledger.LastSequence() != snapshot.Sequence {
		return fmt.Errorf("join snapshot mixes ledger generation %d with row generation %d", snapshot.Ledger.LastSequence(), snapshot.Sequence)
	}
	if snapshot.Index.Version() != snapshot.Sequence {
		return fmt.Errorf("join index generation %d differs from row generation %d", snapshot.Index.Version(), snapshot.Sequence)
	}
	return nil
}

// sideBoundaries returns the row-visible boundaries for one key over the
// requested range at the recorded instant. Tombstone rows are included because
// they change present/deleted status without carrying values.
func sideBoundaries(snapshot Snapshot, key string, valid temporal.Interval, recordedAt int64) []temporal.Interval {
	var out []temporal.Interval
	for _, row := range snapshot.Rows {
		if row.Key != key || !row.Recorded.Contains(recordedAt) {
			continue
		}
		if intersection, ok := row.Valid.Intersection(valid); ok {
			out = append(out, intersection)
		}
	}
	return out
}

func sideFromResult(key string, result Result) JoinSide {
	side := JoinSide{Key: key, Present: result.Found, Deleted: result.Deleted, Root: result.AuditRoot}
	if result.Row == nil {
		return side
	}
	side.Tombstone = result.Row.Tombstone
	side.Value = result.Row.Value
	side.RowID = result.Row.ID
	side.Sequence = result.Row.Sequence
	return side
}

func pointInterval(validAt int64) temporal.Interval {
	if validAt == math.MaxInt64 {
		return temporal.MustInterval(validAt, temporal.Infinity())
	}
	return temporal.MustInterval(validAt, temporal.Finite(validAt+1))
}

func sortedIDs(ids map[string]struct{}) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(ids))
	for id := range ids {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// JoinRangeReference is an index-free oracle for JoinRange. It derives the same
// atomic partition from raw rows and selects each side by exhaustive evaluation
// so tests and verify can compare the indexed path against it.
func JoinRangeReference(rows []temporal.Row, ledger *audit.Ledger, sequence uint64, leftKey, rightKey string, valid temporal.Interval, recordedAt int64, semantics JoinSemantics) (JoinOutput, error) {
	if leftKey == "" || rightKey == "" {
		return JoinOutput{}, fmt.Errorf("join requires both left_key and right_key")
	}
	if semantics != JoinInner && semantics != JoinLeft {
		return JoinOutput{}, fmt.Errorf("join semantics %q must be %q or %q", semantics, JoinInner, JoinLeft)
	}
	if err := valid.Validate(); err != nil {
		return JoinOutput{}, err
	}
	intervals := []temporal.Interval{valid}
	for _, row := range rows {
		if row.Key != leftKey && row.Key != rightKey {
			continue
		}
		if !row.Recorded.Contains(recordedAt) {
			continue
		}
		if intersection, ok := row.Valid.Intersection(valid); ok {
			intervals = append(intervals, intersection)
		}
	}
	partition, err := temporal.Partition(intervals)
	if err != nil {
		return JoinOutput{}, err
	}
	var segments []JoinSegment
	root := ledger.RootAtRecorded(recordedAt)
	for _, piece := range partition {
		clipped, ok := piece.Intersection(valid)
		if !ok {
			continue
		}
		left, err := referenceSide(rows, leftKey, clipped.From, recordedAt, root)
		if err != nil {
			return JoinOutput{}, err
		}
		right, err := referenceSide(rows, rightKey, clipped.From, recordedAt, root)
		if err != nil {
			return JoinOutput{}, err
		}
		segment := JoinSegment{Valid: clipped, Left: left, Right: right}
		segment.Matched = left.Present && right.Present
		segments = append(segments, segment)
	}
	segments = filterJoinSegments(segments, semantics)
	digest, err := audit.SnapshotDigest(rows, ledger.Root(), sequence)
	if err != nil {
		return JoinOutput{}, err
	}
	evidence := JoinEvidence{
		Semantics: semantics, Valid: valid, LeftKey: leftKey, RightKey: rightKey,
		RecordedAt: recordedAt, Generation: sequence, GenerationRoot: ledger.Root(),
		LeftRoot: root, RightRoot: root, SnapshotDigest: digest, Segments: len(segments),
	}
	leftIDs := make(map[string]struct{})
	rightIDs := make(map[string]struct{})
	for _, segment := range segments {
		if segment.Matched {
			evidence.MatchedSegments++
		}
		if segment.Left.RowID != "" {
			leftIDs[segment.Left.RowID] = struct{}{}
		}
		if segment.Right.RowID != "" {
			rightIDs[segment.Right.RowID] = struct{}{}
		}
	}
	evidence.LeftRows = sortedIDs(leftIDs)
	evidence.RightRows = sortedIDs(rightIDs)
	return JoinOutput{Semantics: semantics, Segments: segments, Evidence: evidence}, nil
}

func referenceSide(rows []temporal.Row, key string, validAt, recordedAt int64, root string) (JoinSide, error) {
	side := JoinSide{Key: key, Root: root}
	var selected *temporal.Row
	for idx := range rows {
		row := rows[idx]
		if row.Key != key || !row.Visible(validAt, recordedAt) {
			continue
		}
		if selected != nil {
			return JoinSide{}, fmt.Errorf("oracle found rows %s and %s for key %q at %d/%d", selected.ID, row.ID, key, validAt, recordedAt)
		}
		copy := row.Clone()
		selected = &copy
	}
	if selected == nil {
		return side, nil
	}
	side.Present = !selected.Tombstone
	side.Deleted = selected.Tombstone
	side.Tombstone = selected.Tombstone
	side.Value = selected.Value
	side.RowID = selected.ID
	side.Sequence = selected.Sequence
	return side, nil
}
