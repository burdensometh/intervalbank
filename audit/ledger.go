package audit

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"intervalbank/temporal"
)

const GenesisRoot = "0000000000000000000000000000000000000000000000000000000000000000"

type Change struct {
	Key       string         `json:"key"`
	Closed    []string       `json:"closed,omitempty"`
	Created   []string       `json:"created,omitempty"`
	ValidFrom int64          `json:"valid_from"`
	ValidTo   temporal.Bound `json:"valid_to"`
	Reason    string         `json:"reason,omitempty"`
}

type Receipt struct {
	Sequence      uint64   `json:"sequence"`
	Transaction   string   `json:"transaction"`
	RequestID     string   `json:"request_id"`
	RequestDigest string   `json:"request_digest"`
	RecordedAt    int64    `json:"recorded_at"`
	PreviousRoot  string   `json:"previous_root"`
	Root          string   `json:"root"`
	Changes       []Change `json:"changes"`
	RowCount      int      `json:"row_count"`
	Noop          bool     `json:"noop,omitempty"`
}

type Ledger struct {
	Receipts []Receipt `json:"receipts"`
}

func NewLedger() *Ledger { return &Ledger{} }

func (l *Ledger) Clone() *Ledger {
	if l == nil {
		return NewLedger()
	}
	out := &Ledger{Receipts: make([]Receipt, len(l.Receipts))}
	for idx, receipt := range l.Receipts {
		out.Receipts[idx] = cloneReceipt(receipt)
	}
	return out
}

func (l *Ledger) Root() string {
	if l == nil || len(l.Receipts) == 0 {
		return GenesisRoot
	}
	return l.Receipts[len(l.Receipts)-1].Root
}

func (l *Ledger) LastSequence() uint64 {
	if l == nil || len(l.Receipts) == 0 {
		return 0
	}
	return l.Receipts[len(l.Receipts)-1].Sequence
}

func BuildReceipt(previousRoot string, sequence uint64, transaction, requestID, requestDigest string, recordedAt int64, changes []Change, rowCount int, noop bool) (Receipt, error) {
	if previousRoot == "" {
		previousRoot = GenesisRoot
	}
	if transaction == "" || requestID == "" || requestDigest == "" {
		return Receipt{}, fmt.Errorf("receipt identity and digest are required")
	}
	copyChanges := cloneChanges(changes)
	sort.Slice(copyChanges, func(i, j int) bool {
		if comparison := temporal.CompareEncodedKeys(copyChanges[i].Key, copyChanges[j].Key); comparison != 0 {
			return comparison < 0
		}
		if copyChanges[i].ValidFrom != copyChanges[j].ValidFrom {
			return copyChanges[i].ValidFrom < copyChanges[j].ValidFrom
		}
		return copyChanges[i].ValidTo.Compare(copyChanges[j].ValidTo) < 0
	})
	receipt := Receipt{
		Sequence: sequence, Transaction: transaction, RequestID: requestID,
		RequestDigest: requestDigest, RecordedAt: recordedAt, PreviousRoot: previousRoot,
		Changes: copyChanges, RowCount: rowCount, Noop: noop,
	}
	root, err := receiptRoot(receipt)
	if err != nil {
		return Receipt{}, err
	}
	receipt.Root = root
	return receipt, nil
}

func (l *Ledger) Append(receipt Receipt) error {
	if receipt.PreviousRoot != l.Root() {
		return fmt.Errorf("receipt previous root %s does not match ledger root %s", receipt.PreviousRoot, l.Root())
	}
	if receipt.Sequence != l.LastSequence()+1 {
		return fmt.Errorf("receipt sequence %d does not follow %d", receipt.Sequence, l.LastSequence())
	}
	expected, err := receiptRoot(receipt)
	if err != nil {
		return err
	}
	if expected != receipt.Root {
		return fmt.Errorf("receipt root mismatch: have %s want %s", receipt.Root, expected)
	}
	l.Receipts = append(l.Receipts, cloneReceipt(receipt))
	return nil
}

func (l *Ledger) Validate() error {
	previous := GenesisRoot
	for idx, receipt := range l.Receipts {
		if receipt.Sequence != uint64(idx+1) {
			return fmt.Errorf("receipt %d has sequence %d", idx, receipt.Sequence)
		}
		if receipt.PreviousRoot != previous {
			return fmt.Errorf("receipt %d breaks root chain", idx)
		}
		expected, err := receiptRoot(receipt)
		if err != nil {
			return err
		}
		if expected != receipt.Root {
			return fmt.Errorf("receipt %d root mismatch", idx)
		}
		previous = receipt.Root
	}
	return nil
}

func (l *Ledger) ReceiptAt(sequence uint64) (Receipt, bool) {
	if sequence == 0 || sequence > uint64(len(l.Receipts)) {
		return Receipt{}, false
	}
	return cloneReceipt(l.Receipts[sequence-1]), true
}

// RechainLedger recomputes the hash chain after an in-place key migration.
// Migrated receipts commit to the canonical binary-safe key encoding; their
// changes are re-sorted by raw key bytes and every root (and PreviousRoot
// link) is derived again from the genesis root. The number and sequence of
// receipts is unchanged.
func RechainLedger(l *Ledger) error {
	if l == nil {
		return fmt.Errorf("ledger is nil")
	}
	previous := GenesisRoot
	for idx := range l.Receipts {
		receipt := &l.Receipts[idx]
		sort.SliceStable(receipt.Changes, func(i, j int) bool {
			if comparison := temporal.CompareEncodedKeys(receipt.Changes[i].Key, receipt.Changes[j].Key); comparison != 0 {
				return comparison < 0
			}
			if receipt.Changes[i].ValidFrom != receipt.Changes[j].ValidFrom {
				return receipt.Changes[i].ValidFrom < receipt.Changes[j].ValidFrom
			}
			return receipt.Changes[i].ValidTo.Compare(receipt.Changes[j].ValidTo) < 0
		})
		receipt.PreviousRoot = previous
		root, err := receiptRoot(*receipt)
		if err != nil {
			return err
		}
		receipt.Root = root
		previous = root
	}
	return nil
}

func (l *Ledger) RootAtRecorded(recordedAt int64) string {
	root := GenesisRoot
	for _, receipt := range l.Receipts {
		if receipt.RecordedAt > recordedAt {
			break
		}
		root = receipt.Root
	}
	return root
}

func (l *Ledger) ChangesForKey(key string) []struct {
	Receipt Receipt `json:"receipt"`
	Change  Change  `json:"change"`
} {
	var out []struct {
		Receipt Receipt `json:"receipt"`
		Change  Change  `json:"change"`
	}
	for _, receipt := range l.Receipts {
		for _, change := range receipt.Changes {
			if change.Key == key {
				out = append(out, struct {
					Receipt Receipt `json:"receipt"`
					Change  Change  `json:"change"`
				}{Receipt: cloneReceipt(receipt), Change: change})
			}
		}
	}
	return out
}

func receiptRoot(receipt Receipt) (string, error) {
	copy := receipt
	copy.Root = ""
	encoded, err := json.Marshal(copy)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func RequestDigest(value any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func SnapshotDigest(rows []temporal.Row, root string, sequence uint64) (string, error) {
	copyRows := temporal.CloneRows(rows)
	temporal.SortRows(copyRows)
	payload := struct {
		Rows     []temporal.Row `json:"rows"`
		Root     string         `json:"root"`
		Sequence uint64         `json:"sequence"`
	}{Rows: copyRows, Root: root, Sequence: sequence}
	return RequestDigest(payload)
}

func ExplainParents(rows []temporal.Row, rowID string) ([]temporal.Row, error) {
	byID := make(map[string]temporal.Row, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	start, ok := byID[rowID]
	if !ok {
		return nil, fmt.Errorf("unknown row %s", rowID)
	}
	queue := append([]string(nil), start.Parents...)
	seen := map[string]bool{rowID: true}
	var out []temporal.Row
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		if seen[id] {
			continue
		}
		seen[id] = true
		parent, ok := byID[id]
		if !ok {
			return nil, fmt.Errorf("row %s references missing parent %s", rowID, id)
		}
		out = append(out, parent.Clone())
		queue = append(queue, parent.Parents...)
	}
	temporal.SortRows(out)
	return out, nil
}

func ValidateLineage(rows []temporal.Row) error {
	byID := make(map[string]temporal.Row, len(rows))
	for _, row := range rows {
		if _, exists := byID[row.ID]; exists {
			return fmt.Errorf("duplicate row id %s", row.ID)
		}
		byID[row.ID] = row
	}
	for _, row := range rows {
		for _, parentID := range row.Parents {
			parent, ok := byID[parentID]
			if !ok {
				return fmt.Errorf("row %s has missing parent %s", row.ID, parentID)
			}
			if parent.Key != row.Key {
				return fmt.Errorf("row %s crosses key lineage from %s", row.ID, parentID)
			}
			if parent.Recorded.From >= row.Recorded.From {
				return fmt.Errorf("row %s parent %s is not older", row.ID, parentID)
			}
		}
	}
	return nil
}

func cloneReceipt(receipt Receipt) Receipt {
	out := receipt
	out.Changes = cloneChanges(receipt.Changes)
	return out
}

func cloneChanges(changes []Change) []Change {
	out := make([]Change, len(changes))
	for idx, change := range changes {
		out[idx] = change
		out[idx].Closed = append([]string(nil), change.Closed...)
		out[idx].Created = append([]string(nil), change.Created...)
		sort.Strings(out[idx].Closed)
		sort.Strings(out[idx].Created)
	}
	return out
}

func ShortRoot(root string) string {
	if len(root) <= 12 {
		return root
	}
	return strings.ToLower(root[:12])
}
