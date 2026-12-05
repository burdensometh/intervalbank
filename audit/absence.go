package audit

import (
	"fmt"
	"reflect"

	"intervalbank/temporal"
)

// AbsenceProofFormat tags the portable invisibility-proof envelope.
const AbsenceProofFormat = "intervalbank-absence-proof-v1"

// AbsenceKind is the adjudicated reason a key has no live value at the
// requested (valid instant, recorded instant) point.
type AbsenceKind string

const (
	// AbsenceNeverWritten means the key appears in no row and no receipt
	// change anywhere in the committed ledger.
	AbsenceNeverWritten AbsenceKind = "never_written"
	// AbsenceTombstone means the unique row visible at the point is a
	// tombstone: the fact was written and explicitly deleted at that view.
	AbsenceTombstone AbsenceKind = "tombstone"
	// AbsenceOtherRecordedTime means a row covers the valid instant in valid
	// time but its recorded interval does not contain the requested recorded
	// instant (the fact was recorded later, or already closed earlier).
	AbsenceOtherRecordedTime AbsenceKind = "other_recorded_time"
	// AbsenceValidGap means the key is known in the generation view and its
	// intervals bracket the valid instant, but no interval covers it.
	AbsenceValidGap AbsenceKind = "valid_gap"
)

// OtherTimeRow is a row that covers ValidAt in valid time but is not visible
// at RecordedAt, together with the derived recorded-time relationship.
type OtherTimeRow struct {
	Row            temporal.Row `json:"row"`
	RecordedStatus string       `json:"recorded_status"`
}

const (
	RecordedStatusFuture = "future_recorded" // row.Recorded.From > RecordedAt
	RecordedStatusClosed = "closed_recorded" // row.Recorded.To <= RecordedAt
)

// AbsenceProof is a self-contained, digest-sealed proof that key has no live
// value at (ValidAt, RecordedAt). It bundles:
//
//   - the generation observation (sequence/root of the ledger prefix whose
//     receipts have RecordedAt <= RecordedAt) -- the "generation audit root";
//   - the hash chain proving that generation root (GenerationChain) and the
//     contiguous extension to the producing tip (HistoryChain), so every row
//     for the key across all recorded times is bound to a receipt;
//   - the complete ordered set of rows for the key (KeyRows), which the
//     verifier checks against every Created/Closed id in the chain;
//   - the predecessor/successor intervals in the generation view that clamp
//     ValidAt (Predecessor/Successor);
//   - the tombstone row or the alternative-recorded-time rows when those
//     classifications apply;
//   - a ProofDigest sealing the whole envelope.
//
// Because the envelope is sealed to fixed chain roots and contains its own
// evidence, receipts and rows committed after the proof was produced never
// modify or invalidate it.
type AbsenceProof struct {
	Format          string          `json:"format"`
	Key             string          `json:"key"`
	ValidAt         int64           `json:"valid_at"`
	RecordedAt      int64           `json:"recorded_at"`
	Kind            AbsenceKind     `json:"kind"`
	Generation      RootObservation `json:"generation"`
	GenerationChain ChainProof      `json:"generation_chain"`
	HistoryChain    ChainProof      `json:"history_chain"`
	KeyRows         []temporal.Row  `json:"key_rows"`
	Predecessor     *temporal.Row   `json:"predecessor,omitempty"`
	Successor       *temporal.Row   `json:"successor,omitempty"`
	TombstoneRow    *temporal.Row   `json:"tombstone_row,omitempty"`
	Alternatives    []OtherTimeRow  `json:"alternatives,omitempty"`
	ProofDigest     string          `json:"proof_digest"`
}

// NonExistenceProof is an alias for AbsenceProof for callers using the
// non-existence terminology.
type NonExistenceProof = AbsenceProof

// AbsenceProofSummary is the compact, human/JSON-line friendly view of a
// verified absence proof.
type AbsenceProofSummary struct {
	Format             string      `json:"format"`
	Key                string      `json:"key"`
	ValidAt            int64       `json:"valid_at"`
	RecordedAt         int64       `json:"recorded_at"`
	Kind               AbsenceKind `json:"kind"`
	GenerationSequence uint64      `json:"generation_sequence"`
	GenerationRoot     string      `json:"generation_root"`
	ProducedSequence   uint64      `json:"produced_sequence"`
	ProducedRoot       string      `json:"produced_root"`
	KeyRows            int         `json:"key_rows"`
	HasPredecessor     bool        `json:"has_predecessor"`
	HasSuccessor       bool        `json:"has_successor"`
	TombstoneRowID     string      `json:"tombstone_row_id,omitempty"`
	AlternativeRowIDs  []string    `json:"alternative_row_ids,omitempty"`
	Clamp              string      `json:"clamp,omitempty"`
	ProofDigest        string      `json:"proof_digest"`
}

// Summary projects the proof onto stable scalar fields.
func (p AbsenceProof) Summary() AbsenceProofSummary {
	out := AbsenceProofSummary{
		Format: p.Format, Key: p.Key, ValidAt: p.ValidAt, RecordedAt: p.RecordedAt,
		Kind: p.Kind, GenerationSequence: p.Generation.Sequence, GenerationRoot: p.Generation.Root,
		ProducedSequence: p.HistoryChain.FinalSequence, ProducedRoot: p.HistoryChain.FinalRoot,
		KeyRows: len(p.KeyRows), HasPredecessor: p.Predecessor != nil, HasSuccessor: p.Successor != nil,
		ProofDigest: p.ProofDigest,
	}
	if p.TombstoneRow != nil {
		out.TombstoneRowID = p.TombstoneRow.ID
	}
	for _, alt := range p.Alternatives {
		out.AlternativeRowIDs = append(out.AlternativeRowIDs, alt.Row.ID)
	}
	out.Clamp = p.clampDescription()
	return out
}

// clampDescription renders the neighbor geometry that brackets the target
// point in the generation view, e.g. "[0,10) <= 15 < [20,30)".
func (p AbsenceProof) clampDescription() string {
	var left, right string
	if p.Predecessor != nil {
		left = p.Predecessor.Valid.String()
	} else {
		left = "<none>"
	}
	if p.Successor != nil {
		right = p.Successor.Valid.String()
	} else {
		right = "<none>"
	}
	return fmt.Sprintf("%s around valid_at=%d with %s", left, p.ValidAt, right)
}

// ProveAbsence builds an absence proof for key at (validAt, recordedAt) from
// the complete row set and the hash-chained ledger. The point must not be a
// live visible value; a visible live row is rejected because that fact is
// proved by ProveRow instead.
func ProveAbsence(rows []temporal.Row, ledger *Ledger, key string, validAt, recordedAt int64) (AbsenceProof, error) {
	if key == "" {
		return AbsenceProof{}, fmt.Errorf("absence proof requires a key")
	}
	if ledger == nil {
		return AbsenceProof{}, fmt.Errorf("absence proof requires a ledger")
	}

	// Generation prefix: every receipt committed at or before the known
	// recorded instant forms the audit root a reader at that time observed.
	var generationSequence uint64
	for _, receipt := range ledger.Receipts {
		if receipt.RecordedAt > recordedAt {
			break
		}
		generationSequence = receipt.Sequence
	}
	generationRoot := ledger.RootAtRecorded(recordedAt)

	generationChain := ChainProof{
		AnchorSequence: 0,
		AnchorRoot:     GenesisRoot,
		FinalSequence:  generationSequence,
		FinalRoot:      generationRoot,
	}
	if generationSequence > 0 {
		generationChain.Receipts = make([]Receipt, 0, generationSequence)
		for idx := uint64(0); idx < generationSequence; idx++ {
			generationChain.Receipts = append(generationChain.Receipts, cloneReceipt(ledger.Receipts[idx]))
		}
	}
	historyChain, err := ledger.ProofAfter(generationSequence)
	if err != nil {
		return AbsenceProof{}, err
	}

	keyRows := make([]temporal.Row, 0)
	for _, row := range rows {
		if row.Key == key {
			keyRows = append(keyRows, row.Clone())
		}
	}
	temporal.SortRows(keyRows)

	// The evidence set must be exactly the set of key rows the chain knows.
	if err := checkKeyBinding(key, ledger.Receipts, keyRows); err != nil {
		return AbsenceProof{}, fmt.Errorf("absence evidence is not bound to ledger: %w", err)
	}

	kind, predecessor, successor, tombstone, alternatives, err := classifyAbsence(key, validAt, recordedAt, keyRows)
	if err != nil {
		return AbsenceProof{}, err
	}

	proof := AbsenceProof{
		Format:          AbsenceProofFormat,
		Key:             key,
		ValidAt:         validAt,
		RecordedAt:      recordedAt,
		Kind:            kind,
		Generation:      RootObservation{RecordedAt: recordedAt, Sequence: generationSequence, Root: generationRoot},
		GenerationChain: generationChain,
		HistoryChain:    historyChain,
		KeyRows:         keyRows,
		Predecessor:     predecessor,
		Successor:       successor,
		TombstoneRow:    tombstone,
		Alternatives:    alternatives,
	}
	digest, err := sealAbsenceProof(proof)
	if err != nil {
		return AbsenceProof{}, err
	}
	proof.ProofDigest = digest
	return proof, nil
}

// ProveNonExistence is an alias of ProveAbsence.
func ProveNonExistence(rows []temporal.Row, ledger *Ledger, key string, validAt, recordedAt int64) (AbsenceProof, error) {
	return ProveAbsence(rows, ledger, key, validAt, recordedAt)
}

// VerifyAbsenceProof checks the proof seal, both hash chains and their join to
// the generation root, the complete row/receipt binding for the key, and
// recomputes the classification and neighbor geometry from the embedded
// evidence. It needs no database, export, or network access.
func VerifyAbsenceProof(proof AbsenceProof) error {
	if proof.Format != AbsenceProofFormat {
		return fmt.Errorf("unsupported absence proof format %q", proof.Format)
	}
	if proof.Key == "" {
		return fmt.Errorf("absence proof key is required")
	}
	if proof.ProofDigest == "" {
		return fmt.Errorf("absence proof digest is missing")
	}
	sealed := proof
	sealed.ProofDigest = ""
	expectedDigest, err := RequestDigest(sealed)
	if err != nil {
		return err
	}
	if expectedDigest != proof.ProofDigest {
		return fmt.Errorf("absence proof digest mismatch: envelope was corrupted or altered after sealing")
	}

	if err := VerifyChainProof(proof.GenerationChain); err != nil {
		return fmt.Errorf("generation chain: %w", err)
	}
	if err := VerifyChainProof(proof.HistoryChain); err != nil {
		return fmt.Errorf("history chain: %w", err)
	}

	genSequence := proof.GenerationChain.FinalSequence
	genRoot := proof.GenerationChain.FinalRoot
	if proof.Generation.RecordedAt != proof.RecordedAt ||
		proof.Generation.Sequence != genSequence || proof.Generation.Root != genRoot {
		return fmt.Errorf("generation observation does not match chain tip %d/%s", genSequence, genRoot)
	}
	if proof.HistoryChain.AnchorSequence != genSequence || proof.HistoryChain.AnchorRoot != genRoot {
		return fmt.Errorf("history chain anchor does not continue generation root %d/%s", genSequence, genRoot)
	}

	receipts := make([]Receipt, 0, len(proof.GenerationChain.Receipts)+len(proof.HistoryChain.Receipts))
	receipts = append(receipts, proof.GenerationChain.Receipts...)
	receipts = append(receipts, proof.HistoryChain.Receipts...)
	if uint64(len(receipts)) != proof.HistoryChain.FinalSequence {
		return fmt.Errorf("proof chains do not cover a contiguous ledger prefix: %d receipts vs tip sequence %d", len(receipts), proof.HistoryChain.FinalSequence)
	}
	for idx, receipt := range receipts {
		if receipt.Sequence != uint64(idx+1) {
			return fmt.Errorf("proof receipt at position %d has sequence %d", idx, receipt.Sequence)
		}
		if idx > 0 && receipt.RecordedAt <= receipts[idx-1].RecordedAt {
			return fmt.Errorf("proof receipt %d has non-increasing recorded_at", receipt.Sequence)
		}
	}
	for _, receipt := range proof.GenerationChain.Receipts {
		if receipt.RecordedAt > proof.RecordedAt {
			return fmt.Errorf("generation chain receipt %d is recorded after target time %d", receipt.Sequence, proof.RecordedAt)
		}
	}
	for _, receipt := range proof.HistoryChain.Receipts {
		if receipt.RecordedAt <= proof.RecordedAt {
			return fmt.Errorf("extension chain receipt %d belongs to the generation prefix", receipt.Sequence)
		}
	}

	if err := checkKeyBinding(proof.Key, receipts, proof.KeyRows); err != nil {
		return err
	}

	kind, predecessor, successor, tombstone, alternatives, err := classifyAbsence(proof.Key, proof.ValidAt, proof.RecordedAt, proof.KeyRows)
	if err != nil {
		return err
	}
	if kind != proof.Kind {
		return fmt.Errorf("proof kind %q disagrees with recomputed classification %q", proof.Kind, kind)
	}
	if err := compareBracket("predecessor", proof.Predecessor, predecessor, proof.KeyRows); err != nil {
		return err
	}
	if err := compareBracket("successor", proof.Successor, successor, proof.KeyRows); err != nil {
		return err
	}
	if !sameRowRecord(proof.TombstoneRow, tombstone) {
		return fmt.Errorf("tombstone evidence does not match recomputed visible tombstone")
	}
	if len(proof.Alternatives) != len(alternatives) {
		return fmt.Errorf("alternative recorded-time rows count mismatch: proof %d recomputed %d", len(proof.Alternatives), len(alternatives))
	}
	proofAlt := make(map[string]OtherTimeRow, len(proof.Alternatives))
	for _, alt := range proof.Alternatives {
		proofAlt[alt.Row.ID] = alt
	}
	for _, want := range alternatives {
		got, ok := proofAlt[want.Row.ID]
		if !ok {
			return fmt.Errorf("proof omits alternative recorded-time row %s", want.Row.ID)
		}
		if got.RecordedStatus != want.RecordedStatus || !sameRowRecord(&got.Row, &want.Row) {
			return fmt.Errorf("alternative row %s evidence mismatch", want.Row.ID)
		}
	}
	return nil
}

// VerifyNonExistenceProof is an alias of VerifyAbsenceProof.
func VerifyNonExistenceProof(proof AbsenceProof) error {
	return VerifyAbsenceProof(proof)
}

// checkKeyBinding proves that keyRows is exactly the set of rows the embedded
// receipt chain introduces or closes for key, and that every row's identity
// and recorded interval agree with its introducing/closing receipts.
func checkKeyBinding(key string, receipts []Receipt, keyRows []temporal.Row) error {
	byID := make(map[string]temporal.Row, len(keyRows))
	for _, row := range keyRows {
		if row.Key != key {
			return fmt.Errorf("evidence row %s belongs to key %q, not %q", row.ID, row.Key, key)
		}
		if err := row.Validate(); err != nil {
			return fmt.Errorf("evidence row %s invalid: %w", row.ID, err)
		}
		if _, exists := byID[row.ID]; exists {
			return fmt.Errorf("duplicate evidence row id %s", row.ID)
		}
		byID[row.ID] = row
	}

	receiptBySequence := make(map[uint64]Receipt, len(receipts))
	createdByKey := make(map[string]uint64)
	closedByKey := make(map[string]uint64)
	for _, receipt := range receipts {
		receiptBySequence[receipt.Sequence] = receipt
		for _, change := range receipt.Changes {
			if change.Key != key {
				continue
			}
			for _, id := range change.Created {
				if prior, exists := createdByKey[id]; exists {
					return fmt.Errorf("row %s created by both receipt %d and %d for key %q", id, prior, receipt.Sequence, key)
				}
				createdByKey[id] = receipt.Sequence
			}
			for _, id := range change.Closed {
				closedByKey[id] = receipt.Sequence
			}
		}
	}

	for id, sequence := range createdByKey {
		row, ok := byID[id]
		if !ok {
			return fmt.Errorf("receipt %d introduces key row %s missing from proof evidence", sequence, id)
		}
		if row.Sequence != sequence {
			return fmt.Errorf("row %s sequence %d does not match introducing receipt %d", id, row.Sequence, sequence)
		}
		receipt := receiptBySequence[sequence]
		if row.Transaction != receipt.Transaction || row.RequestID != receipt.RequestID {
			return fmt.Errorf("row %s identity does not match introducing receipt %d", id, sequence)
		}
		if row.Recorded.From != receipt.RecordedAt && sequence != 1 {
			return fmt.Errorf("row %s recorded-from %d does not match receipt time %d", id, row.Recorded.From, receipt.RecordedAt)
		}
	}
	for _, row := range keyRows {
		if _, ok := createdByKey[row.ID]; !ok {
			return fmt.Errorf("key row %s is not introduced by any receipt in the proof chain", row.ID)
		}
	}
	for id, sequence := range closedByKey {
		row, ok := byID[id]
		if !ok {
			return fmt.Errorf("receipt %d closes key row %s missing from proof evidence", sequence, id)
		}
		closing := receiptBySequence[sequence]
		if row.Recorded.To.Infinite {
			return fmt.Errorf("closed key row %s still has an open recorded interval", id)
		}
		if row.Recorded.To.Value != closing.RecordedAt {
			return fmt.Errorf("closed key row %s recorded-to %d does not match closing receipt time %d", id, row.Recorded.To.Value, closing.RecordedAt)
		}
	}
	return nil
}

// classifyAbsence adjudicates the point from the complete key row history and
// returns the kind plus the explicit neighbor/evidence rows. It is the single
// semantic implementation shared by proof production and verification.
func classifyAbsence(key string, validAt, recordedAt int64, keyRows []temporal.Row) (AbsenceKind, *temporal.Row, *temporal.Row, *temporal.Row, []OtherTimeRow, error) {
	visible := make([]temporal.Row, 0, len(keyRows))
	for _, row := range keyRows {
		if row.Recorded.Contains(recordedAt) {
			visible = append(visible, row.Clone())
		}
	}
	temporal.SortRows(visible)

	var covers []temporal.Row
	var predecessor, successor *temporal.Row
	for idx := range visible {
		row := visible[idx]
		if row.Valid.Contains(validAt) {
			covers = append(covers, row.Clone())
		}
		if row.Valid.From <= validAt {
			rowCopy := row.Clone()
			predecessor = &rowCopy // sorted ascending by Valid.From; last such wins
		} else if successor == nil {
			rowCopy := row.Clone()
			successor = &rowCopy
		}
	}
	if len(covers) > 1 {
		return "", nil, nil, nil, nil, fmt.Errorf("key %q has %d simultaneously visible rows at valid=%d recorded=%d", key, len(covers), validAt, recordedAt)
	}
	if len(covers) == 1 {
		cover := covers[0]
		if !cover.Tombstone {
			return "", nil, nil, nil, nil, fmt.Errorf("key %q is live-visible at valid=%d recorded=%d via row %s; use a row proof for visible facts", key, validAt, recordedAt, cover.ID)
		}
		tombstone := cover
		return AbsenceTombstone, predecessor, successor, &tombstone, nil, nil
	}

	var alternatives []OtherTimeRow
	for _, row := range keyRows {
		if !row.Valid.Contains(validAt) {
			continue
		}
		status := RecordedStatusFuture
		switch {
		case row.Recorded.From > recordedAt:
			status = RecordedStatusFuture
		case !row.Recorded.To.Infinite && row.Recorded.To.Value <= recordedAt:
			status = RecordedStatusClosed
		default:
			// A covering row that is not recorded-visible must fall into one
			// of the two recorded-interval gaps; anything else is a model bug.
			return "", nil, nil, nil, nil, fmt.Errorf("key row %s covers valid %d but its recorded interval %s contains %d unexpectedly", row.ID, validAt, row.Recorded.String(), recordedAt)
		}
		alternatives = append(alternatives, OtherTimeRow{Row: row.Clone(), RecordedStatus: status})
	}
	sortOtherTimeRows(alternatives)

	switch {
	case len(keyRows) == 0:
		return AbsenceNeverWritten, predecessor, successor, nil, nil, nil
	case len(alternatives) > 0:
		return AbsenceOtherRecordedTime, predecessor, successor, nil, alternatives, nil
	default:
		return AbsenceValidGap, predecessor, successor, nil, nil, nil
	}
}

func sortOtherTimeRows(rows []OtherTimeRow) {
	for i := 1; i < len(rows); i++ {
		for j := i; j > 0 && rows[j-1].Row.ID > rows[j].Row.ID; j-- {
			rows[j-1], rows[j] = rows[j], rows[j-1]
		}
	}
}

func sealAbsenceProof(proof AbsenceProof) (string, error) {
	sealed := proof
	sealed.ProofDigest = ""
	return RequestDigest(sealed)
}

func compareBracket(name string, got, want *temporal.Row, keyRows []temporal.Row) error {
	if (got == nil) != (want == nil) {
		return fmt.Errorf("proof %s bracket presence mismatch", name)
	}
	if got == nil {
		return nil
	}
	if got.ID != want.ID || !sameRowRecord(got, want) {
		return fmt.Errorf("proof %s bracket %s does not match recomputed neighbor %s", name, got.ID, want.ID)
	}
	for _, row := range keyRows {
		if row.ID == got.ID {
			if !sameRowRecord(got, &row) {
				return fmt.Errorf("proof %s bracket row %s differs from key evidence", name, got.ID)
			}
			return nil
		}
	}
	return fmt.Errorf("proof %s bracket row %s is absent from key evidence", name, got.ID)
}

func sameRowRecord(a, b *temporal.Row) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return reflect.DeepEqual(a, b)
}
